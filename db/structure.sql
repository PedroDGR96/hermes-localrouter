-- Universal SaaS Schema
-- Ensures pgcrypto extension exists safely
CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public;

-- Grant permissions to app user
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO app;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO app;

-- Tenant table (universal, domain-agnostic)
CREATE TABLE tenants (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name varchar(255) NOT NULL,
  timezone varchar(255) NOT NULL,
  created_at timestamp NOT NULL DEFAULT now(),
  updated_at timestamp NOT NULL DEFAULT now()
);

-- Enable RLS on tenants
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;

-- Tenant isolation policy using GUC
CREATE POLICY tenant_isolation ON tenants
  USING (tenant_id = current_setting('app.tenant_id')::uuid);

-- Users table with tenant_id (universal)
CREATE TABLE users (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id uuid NOT NULL REFERENCES tenants(id),
  email varchar(255) NOT NULL,
  password_digest varchar(255) NOT NULL,
  created_at timestamp NOT NULL DEFAULT now(),
  updated_at timestamp NOT NULL DEFAULT now()
);

-- Enable RLS on users
ALTER TABLE users ENABLE ROW LEVEL SECURITY;

-- Users RLS policy using GUC
CREATE POLICY user_tenant_isolation ON users
  USING (tenant_id = current_setting('app.tenant_id')::uuid);

-- Indexes for performance
CREATE INDEX idx_users_tenant_id ON users(tenant_id);
CREATE INDEX idx_tenants_tenant_id ON tenants(tenant_id);

-- Sample audit log table (universal)
CREATE TABLE audit_logs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id uuid REFERENCES tenants(id),
  action varchar(255) NOT NULL,
  resource_type varchar(255) NOT NULL,
  resource_id uuid,
  actor_id uuid,
  metadata jsonb DEFAULT '{}',
  created_at timestamp NOT NULL DEFAULT now()
);

-- Enable RLS on audit_logs
ALTER TABLE audit_logs ENABLE ROW LEVEL SECURITY;

-- Audit LRS policy
CREATE POLICY audit_log_tenant_isolation ON audit_logs
  USING (tenant_id = current_setting('app.tenant_id')::uuid);
