module Tenancy
  mattr_reader :tenant_id

  # SET LOCAL / RESET pattern (same as FoodTruck Ops, attribute name generalized)
  def self.with_tenant(tenant)
    if tenant.is_a?(ApplicationRecord)
      tenant_id = tenant.id
    elsif [Integer, String].include?(tenant.class)
      tenant_id = tenant
    else
      raise ArgumentError, "Expected a Record, Integer, or String"
    end

    # SET LOCAL is the same pattern, just attribute name generalized
    # This sets the GUC per PostgreSQL guidance in the framework
    ActiveRecord::Base.connection.execute("SET LOCAL app.tenant_id = '#{tenant_id}'")
    begin
      # Store in Ruby constant for in-memory lookup
      @@tenant_id = tenant_id
      Mattr_reader(:tenant_id) { @@tenant_id }
      yield
    ensure
      # RESET the GUC
      ActiveRecord::Base.connection.execute("RESET app.tenant_id")
      # Also clear Ruby constant
      @@tenant_id = nil
    end
  end

  # TenantNotSetError generalized from FoodTruck Ops
  class TenantNotSetError < StandardError
    def message
      "No current tenant has been set. Use Tenancy.with_tenant { ... }"
    end
  end

  # Helper method for models to check tenancy
  def self.current_tenant_id
    @@tenant_id
  end
end
