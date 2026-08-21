class AddTenantToUsers < ActiveRecord::Migration[8.1]
  def change
    add_column :users, :tenant_id, :uuid
    add_index :users, :tenant_id
  end
end
