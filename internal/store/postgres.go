package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore is the production PostgreSQL implementation of Store.
type PGStore struct {
	pool        *pgxpool.Pool
	artifactDir string
}

func NewPGStore(ctx context.Context, dsn string) (*PGStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pg ping: %w", err)
	}
	dir := os.Getenv("OPSPI_ARTIFACT_DIR")
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "opspi-artifacts")
	}
	_ = os.MkdirAll(dir, 0o755)
	return &PGStore{pool: pool, artifactDir: dir}, nil
}

func (p *PGStore) CreateOrReuseActiveIncident(ctx context.Context, inc Incident) (Incident, bool, error) {
	if inc.ID == "" {
		inc.ID = uuid.NewString()
	}
	if inc.Status == "" {
		inc.Status = StatusPending
	}
	if inc.Phase == "" {
		inc.Phase = "triage"
	}

	// Rely on partial unique index idx_incidents_active_fingerprint for atomic active deduplication.
	const insertSQL = `
		INSERT INTO incidents (id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (tenant_id, alert_fingerprint)
		WHERE status IN ('pending', 'running', 'waiting_approval')
		DO NOTHING
		RETURNING id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
		          active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at`

	created, err := scanIncident(p.pool.QueryRow(ctx, insertSQL,
		inc.ID, inc.TenantID, inc.AlertFingerprint, inc.AlertName, inc.Service, inc.Severity, inc.Summary, inc.Status, inc.Phase,
	))
	if err == nil {
		return created, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Incident{}, false, err
	}

	const selectActiveSQL = `
		SELECT id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
		       active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at
		FROM incidents
		WHERE tenant_id = $1 AND alert_fingerprint = $2 AND status IN ('pending', 'running', 'waiting_approval')
		LIMIT 1`

	existing, err := scanIncident(p.pool.QueryRow(ctx, selectActiveSQL, inc.TenantID, inc.AlertFingerprint))
	if err != nil {
		return Incident{}, false, err
	}
	return existing, true, nil
}

func (p *PGStore) GetIncident(ctx context.Context, tenantID, id string) (Incident, error) {
	const q = `
		SELECT id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
		       active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at
		FROM incidents WHERE id = $1`
	inc, err := scanIncident(p.pool.QueryRow(ctx, q, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Incident{}, ErrNotFound
		}
		return Incident{}, err
	}
	if tenantID != "" && inc.TenantID != tenantID {
		return Incident{}, ErrForbidden
	}
	return inc, nil
}

func (p *PGStore) ListIncidents(ctx context.Context, tenantID string, limit int) ([]Incident, error) {
	limit = normalizeListLimit(limit)
	var (
		rows pgx.Rows
		err  error
	)
	if tenantID != "" {
		const q = `
			SELECT id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
			       active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at
			FROM incidents
			WHERE tenant_id = $1
			ORDER BY created_at DESC
			LIMIT $2`
		rows, err = p.pool.Query(ctx, q, tenantID, limit)
	} else {
		const q = `
			SELECT id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
			       active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at
			FROM incidents
			ORDER BY created_at DESC
			LIMIT $1`
		rows, err = p.pool.Query(ctx, q, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Incident, 0)
	for rows.Next() {
		inc, err := scanIncident(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inc)
	}
	return out, rows.Err()
}

func (p *PGStore) ListActiveIncidents(ctx context.Context) ([]Incident, error) {
	const q = `
		SELECT id, tenant_id, alert_fingerprint, alert_name, service, severity, summary, status, phase,
		       active_node_id, total_tokens, metrics_json, result_json, error_message, created_at, updated_at
		FROM incidents
		WHERE status IN ('pending', 'running', 'waiting_approval')
		ORDER BY created_at ASC, id ASC`
	rows, err := p.pool.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Incident, 0)
	for rows.Next() {
		inc, err := scanIncident(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inc)
	}
	return out, rows.Err()
}

func (p *PGStore) UpdateIncidentState(ctx context.Context, id, status, phase string, activeNodeID *string, resultJSON json.RawMessage, errMsg string) error {
	var resParam any
	if len(resultJSON) > 0 {
		resParam = []byte(resultJSON)
	}
	const q = `
		UPDATE incidents
		SET status = COALESCE(NULLIF($2, ''), status),
		    phase = COALESCE(NULLIF($3, ''), phase),
		    active_node_id = COALESCE($4::uuid, active_node_id),
		    result_json = COALESCE($5::jsonb, result_json),
		    error_message = CASE WHEN $6 <> '' THEN $6 ELSE error_message END,
		    updated_at = now()
		WHERE id = $1`
	tag, err := p.pool.Exec(ctx, q, id, status, phase, activeNodeID, resParam, errMsg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PGStore) UpdateIncidentMetrics(ctx context.Context, id string, totalTokens int, metricsJSON json.RawMessage) error {
	if totalTokens < 0 {
		totalTokens = 0
	}
	var metricsParam any
	if len(metricsJSON) > 0 {
		metricsParam = []byte(metricsJSON)
	}
	const q = `
		UPDATE incidents
		SET total_tokens = $2,
		    metrics_json = COALESCE($3::jsonb, metrics_json),
		    updated_at = now()
		WHERE id = $1`
	tag, err := p.pool.Exec(ctx, q, id, totalTokens, metricsParam)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *PGStore) AppendSessionNode(ctx context.Context, node SessionNode) (SessionNode, error) {
	if node.ID == "" {
		node.ID = uuid.NewString()
	}
	if node.BranchName == "" {
		node.BranchName = "main"
	}
	if node.BranchStatus == "" {
		node.BranchStatus = "active"
	}
	if len(node.ContentJSON) == 0 {
		node.ContentJSON = json.RawMessage(`{}`)
	}

	const q = `
		INSERT INTO session_nodes (id, incident_id, parent_id, branch_name, branch_status, role, content_json, pinned_evidence, seq_no)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9)
		RETURNING created_at`
	if err := p.pool.QueryRow(ctx, q,
		node.ID, node.IncidentID, node.ParentID, node.BranchName, node.BranchStatus, node.Role, []byte(node.ContentJSON), node.PinnedEvidence, node.SeqNo,
	).Scan(&node.CreatedAt); err != nil {
		return SessionNode{}, err
	}
	return node, nil
}

func (p *PGStore) ListSessionNodes(ctx context.Context, tenantID, incidentID string) ([]SessionNode, error) {
	if _, err := p.GetIncident(ctx, tenantID, incidentID); err != nil {
		return nil, err
	}

	const q = `
		SELECT id, incident_id, parent_id, branch_name, branch_status, role, content_json, pinned_evidence, seq_no, created_at
		FROM session_nodes
		WHERE incident_id = $1
		ORDER BY seq_no ASC, created_at ASC`
	rows, err := p.pool.Query(ctx, q, incidentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []SessionNode
	for rows.Next() {
		var n SessionNode
		var raw []byte
		if err := rows.Scan(&n.ID, &n.IncidentID, &n.ParentID, &n.BranchName, &n.BranchStatus, &n.Role, &raw, &n.PinnedEvidence, &n.SeqNo, &n.CreatedAt); err != nil {
			return nil, err
		}
		n.ContentJSON = raw
		out = append(out, n)
	}
	return out, rows.Err()
}

func (p *PGStore) CreateApproval(ctx context.Context, a ToolApproval) (ToolApproval, error) {
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	if a.Status == "" {
		a.Status = ApprovalPending
	}
	if len(a.ArgsJSON) == 0 {
		a.ArgsJSON = json.RawMessage(`{}`)
	}

	const q = `
		INSERT INTO tool_approvals (id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8)
		RETURNING created_at`
	if err := p.pool.QueryRow(ctx, q,
		a.ID, a.IncidentID, a.TenantID, a.ToolCallID, a.ToolName, []byte(a.ArgsJSON), a.RiskLevel, a.Status,
	).Scan(&a.CreatedAt); err != nil {
		return ToolApproval{}, err
	}
	return a, nil
}

func (p *PGStore) GetApproval(ctx context.Context, tenantID, id string) (ToolApproval, error) {
	const q = `
		SELECT id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status, reviewer, decision_reason, created_at, decided_at
		FROM tool_approvals WHERE id = $1`
	a, err := scanApproval(p.pool.QueryRow(ctx, q, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ToolApproval{}, ErrNotFound
		}
		return ToolApproval{}, err
	}
	if tenantID != "" && a.TenantID != tenantID {
		return ToolApproval{}, ErrForbidden
	}
	return a, nil
}

func (p *PGStore) ListApprovalsByIncident(ctx context.Context, tenantID, incidentID string) ([]ToolApproval, error) {
	if _, err := p.GetIncident(ctx, tenantID, incidentID); err != nil {
		return nil, err
	}
	const q = `
		SELECT id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status, reviewer, decision_reason, created_at, decided_at
		FROM tool_approvals WHERE incident_id = $1 ORDER BY created_at DESC`
	rows, err := p.pool.Query(ctx, q, incidentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ToolApproval
	for rows.Next() {
		var a ToolApproval
		var raw []byte
		if err := rows.Scan(&a.ID, &a.IncidentID, &a.TenantID, &a.ToolCallID, &a.ToolName, &raw, &a.RiskLevel, &a.Status, &a.Reviewer, &a.DecisionReason, &a.CreatedAt, &a.DecidedAt); err != nil {
			return nil, err
		}
		a.ArgsJSON = raw
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *PGStore) ListPendingApprovals(ctx context.Context) ([]ToolApproval, error) {
	const q = `
		SELECT id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status, reviewer, decision_reason, created_at, decided_at
		FROM tool_approvals
		WHERE status = 'pending'
		ORDER BY created_at ASC, id ASC`
	rows, err := p.pool.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ToolApproval, 0)
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *PGStore) DecideApproval(ctx context.Context, tenantID, id, status, reviewer, reason string) (ToolApproval, error) {
	existing, err := p.GetApproval(ctx, tenantID, id)
	if err != nil {
		return ToolApproval{}, err
	}
	if existing.Status != ApprovalPending {
		return existing, ErrAlreadyDecided
	}

	const q = `
		UPDATE tool_approvals
		SET status = $2, reviewer = $3, decision_reason = $4, decided_at = now()
		WHERE id = $1 AND status = 'pending'
		RETURNING id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status, reviewer, decision_reason, created_at, decided_at`
	updated, err := scanApproval(p.pool.QueryRow(ctx, q, id, status, reviewer, reason))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return existing, ErrAlreadyDecided
		}
		return ToolApproval{}, err
	}
	return updated, nil
}

func (p *PGStore) CancelPendingApprovals(ctx context.Context, incidentID, reason string) ([]ToolApproval, error) {
	const q = `
		UPDATE tool_approvals
		SET status = 'cancelled', decision_reason = $2, decided_at = now()
		WHERE incident_id = $1 AND status = 'pending'
		RETURNING id, incident_id, tenant_id, tool_call_id, tool_name, args_json, risk_level, status, reviewer, decision_reason, created_at, decided_at`
	rows, err := p.pool.Query(ctx, q, incidentID, reason)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ToolApproval
	for rows.Next() {
		var a ToolApproval
		var raw []byte
		if err := rows.Scan(&a.ID, &a.IncidentID, &a.TenantID, &a.ToolCallID, &a.ToolName, &raw, &a.RiskLevel, &a.Status, &a.Reviewer, &a.DecisionReason, &a.CreatedAt, &a.DecidedAt); err != nil {
			return nil, err
		}
		a.ArgsJSON = raw
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *PGStore) UpdateBranchStatus(ctx context.Context, incidentID, branchName, branchStatus string) error {
	const q = `UPDATE session_nodes SET branch_status = $3 WHERE incident_id = $1 AND branch_name = $2`
	_, err := p.pool.Exec(ctx, q, incidentID, branchName, branchStatus)
	return err
}

func (p *PGStore) SaveArtifact(ctx context.Context, a ToolArtifact, rawContent string) (ToolArtifact, error) {
	if a.ID == "" {
		a.ID = uuid.NewString()
	}
	a.ByteSize = len(rawContent)
	blobPath := filepath.Join(p.artifactDir, a.IncidentID+"_"+a.ID+".txt")
	if err := os.WriteFile(blobPath, []byte(rawContent), 0o644); err != nil {
		return ToolArtifact{}, fmt.Errorf("write artifact blob: %w", err)
	}
	a.RawStorageKey = blobPath

	const q = `
		INSERT INTO tool_artifacts (id, incident_id, tool_call_id, summary_text, raw_storage_key, byte_size)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING created_at`
	if err := p.pool.QueryRow(ctx, q,
		a.ID, a.IncidentID, a.ToolCallID, a.SummaryText, a.RawStorageKey, a.ByteSize,
	).Scan(&a.CreatedAt); err != nil {
		return ToolArtifact{}, err
	}
	return a, nil
}

func (p *PGStore) GetArtifact(ctx context.Context, tenantID, incidentID, artifactID string) (ToolArtifact, error) {
	if _, err := p.GetIncident(ctx, tenantID, incidentID); err != nil {
		return ToolArtifact{}, err
	}
	const q = `
		SELECT id, incident_id, tool_call_id, summary_text, raw_storage_key, byte_size, created_at
		FROM tool_artifacts WHERE id = $1 AND incident_id = $2`
	var a ToolArtifact
	if err := p.pool.QueryRow(ctx, q, artifactID, incidentID).Scan(
		&a.ID, &a.IncidentID, &a.ToolCallID, &a.SummaryText, &a.RawStorageKey, &a.ByteSize, &a.CreatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ToolArtifact{}, ErrNotFound
		}
		return ToolArtifact{}, err
	}
	raw, err := os.ReadFile(a.RawStorageKey)
	if err == nil {
		a.RawContent = string(raw)
	}
	return a, nil
}

func (p *PGStore) Close() error {
	p.pool.Close()
	return nil
}

func scanIncident(row pgx.Row) (Incident, error) {
	var inc Incident
	var metricsRaw []byte
	var raw []byte
	var created, updated time.Time
	if err := row.Scan(
		&inc.ID, &inc.TenantID, &inc.AlertFingerprint, &inc.AlertName, &inc.Service, &inc.Severity, &inc.Summary,
		&inc.Status, &inc.Phase, &inc.ActiveNodeID, &inc.TotalTokens, &metricsRaw, &raw, &inc.ErrorMessage, &created, &updated,
	); err != nil {
		return Incident{}, err
	}
	inc.MetricsJSON = NormalizeMetricsJSON(metricsRaw)
	inc.ResultJSON = raw
	inc.CreatedAt = created
	inc.UpdatedAt = updated
	return inc, nil
}

func scanApproval(row pgx.Row) (ToolApproval, error) {
	var a ToolApproval
	var raw []byte
	if err := row.Scan(
		&a.ID, &a.IncidentID, &a.TenantID, &a.ToolCallID, &a.ToolName, &raw,
		&a.RiskLevel, &a.Status, &a.Reviewer, &a.DecisionReason, &a.CreatedAt, &a.DecidedAt,
	); err != nil {
		return ToolApproval{}, err
	}
	a.ArgsJSON = raw
	return a, nil
}
