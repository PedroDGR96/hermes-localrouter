class CreateTenants < ActiveRecord::Migration[8.1]
  def change
    create_table :tenants do |t|
      t.string :name, null: false
      t.string :timezone, null: false
      t.uuid :tenant_id, null: false
      t.timestamps
    end
    add_index :tenants, :tenant_id, unique: true
  end
end
