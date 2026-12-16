"""Frozen catalog pipeline schema; application models are not imported by the migration."""

from alembic import op

revision = "20270103_catalog_step1"
down_revision = "20270102_purge_domain_events"
branch_labels = None
depends_on = None


UPGRADE_SQL = (
    """
    CREATE TABLE catalog_generations (
        model_id VARCHAR(255),
        model_version INTEGER,
        dimension INTEGER,
        embedding_space VARCHAR(100),
        text_preparation_version INTEGER DEFAULT '1' NOT NULL,
        target_revision BIGINT NOT NULL,
        status VARCHAR(20) DEFAULT 'building' NOT NULL,
        total_products BIGINT DEFAULT '0' NOT NULL,
        indexed_products BIGINT DEFAULT '0' NOT NULL,
        cancel_requested BOOLEAN DEFAULT false NOT NULL,
        error_code VARCHAR(100),
        completed_at TIMESTAMP WITH TIME ZONE,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT fk_catalog_generations_model FOREIGN KEY(model_id, model_version)
    REFERENCES llm_models (model_id, version) ON DELETE RESTRICT,
        CONSTRAINT ck_catalog_generations_model_version CHECK (model_version > 0),
        CONSTRAINT ck_catalog_generations_model_pair CHECK ((model_id IS NULL) =
    (model_version IS NULL)),
        CONSTRAINT ck_catalog_generations_keyword_space CHECK (model_id IS NOT NULL OR
    (dimension IS NULL AND embedding_space IS NULL)),
        CONSTRAINT ck_catalog_generations_dimension CHECK (dimension IS NULL OR dimension >
    0),
        CONSTRAINT ck_catalog_generations_status CHECK (status IN
    ('building','active','retired','failed','cancelled')),
        CONSTRAINT ck_catalog_generations_counts CHECK (target_revision > 0 AND
    total_products >= 0 AND indexed_products >= 0 AND indexed_products <= total_products),
        CONSTRAINT ck_catalog_generations_active_dimension CHECK (status <> 'active' OR
    (indexed_products = total_products AND (model_id IS NULL OR (dimension IS NOT NULL AND
    embedding_space IS NOT NULL)))),
        CONSTRAINT uq_catalog_generations_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_generations_project FOREIGN KEY(project_id) REFERENCES
    projects (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE INDEX ix_catalog_generations_status ON catalog_generations (project_id, status)
    """,
    """
    CREATE UNIQUE INDEX uq_catalog_generations_active ON catalog_generations (project_id)
    WHERE status = 'active'
    """,
    """
    CREATE TABLE catalog_settings (
        revision INTEGER DEFAULT '1' NOT NULL,
        source_id VARCHAR(36),
        source_revision INTEGER DEFAULT '1' NOT NULL,
        catalog_revision BIGINT DEFAULT '1' NOT NULL,
        active_generation_id VARCHAR(36),
        price_ttl_seconds INTEGER,
        stock_ttl_seconds INTEGER,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_catalog_settings_project UNIQUE (project_id),
        CONSTRAINT fk_catalog_settings_source FOREIGN KEY(project_id, source_id) REFERENCES
    catalog_sources (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT fk_catalog_settings_active_generation FOREIGN KEY(project_id,
    active_generation_id) REFERENCES catalog_generations (project_id, id) ON DELETE
    RESTRICT,
        CONSTRAINT ck_catalog_settings_revisions CHECK (revision > 0 AND catalog_revision >
    0 AND source_revision > 0),
        CONSTRAINT ck_catalog_settings_price_ttl CHECK (price_ttl_seconds IS NULL OR
    price_ttl_seconds > 0),
        CONSTRAINT ck_catalog_settings_stock_ttl CHECK (stock_ttl_seconds IS NULL OR
    stock_ttl_seconds > 0),
        CONSTRAINT uq_catalog_settings_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_settings_project FOREIGN KEY(project_id) REFERENCES projects
    (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE catalog_upload_sessions (
        import_id VARCHAR(36) NOT NULL,
        file_key VARCHAR(100) NOT NULL,
        filename VARCHAR(255) NOT NULL,
        format VARCHAR(10) NOT NULL,
        content_type VARCHAR(150) NOT NULL,
        expected_size BIGINT NOT NULL,
        received_size BIGINT DEFAULT '0' NOT NULL,
        sha256 VARCHAR(64) NOT NULL,
        part_size INTEGER DEFAULT '8388608' NOT NULL,
        total_parts INTEGER NOT NULL,
        received_parts INTEGER DEFAULT '0' NOT NULL,
        status VARCHAR(20) DEFAULT 'uploading' NOT NULL,
        revision INTEGER DEFAULT '1' NOT NULL,
        storage_key VARCHAR(255),
        expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
        completed_at TIMESTAMP WITH TIME ZONE,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_catalog_upload_import_id UNIQUE (project_id, import_id, id),
        CONSTRAINT uq_catalog_upload_file UNIQUE (project_id, import_id, file_key),
        CONSTRAINT fk_catalog_upload_import FOREIGN KEY(project_id, import_id) REFERENCES
    catalog_imports (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT ck_catalog_upload_format CHECK (format IN ('csv','xlsx')),
        CONSTRAINT ck_catalog_upload_status CHECK (status IN
    ('uploading','assembled','verifying','ready','failed','expired','cancelled')),
        CONSTRAINT ck_catalog_upload_counts CHECK (expected_size > 0 AND received_size >= 0
    AND received_size <= expected_size AND part_size > 0 AND total_parts > 0 AND
    received_parts >= 0 AND received_parts <= total_parts AND revision > 0),
        CONSTRAINT ck_catalog_upload_sha256 CHECK (sha256 ~ '^[0-9a-f]{64}$'),
        CONSTRAINT ck_catalog_upload_expiry CHECK (expires_at > created_at),
        CONSTRAINT uq_catalog_upload_sessions_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_upload_sessions_project FOREIGN KEY(project_id) REFERENCES
    projects (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE INDEX ix_catalog_upload_expiry ON catalog_upload_sessions (status, expires_at)
    """,
    """
    CREATE TABLE catalog_upload_parts (
        upload_id VARCHAR(36) NOT NULL,
        part_number INTEGER NOT NULL,
        size_bytes INTEGER NOT NULL,
        byte_offset BIGINT NOT NULL,
        sha256 VARCHAR(64) NOT NULL,
        storage_key VARCHAR(255) NOT NULL,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_catalog_upload_part UNIQUE (project_id, upload_id, part_number),
        CONSTRAINT fk_catalog_part_upload FOREIGN KEY(project_id, upload_id) REFERENCES
    catalog_upload_sessions (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT ck_catalog_part_bounds CHECK (part_number > 0 AND size_bytes > 0 AND
    byte_offset >= 0),
        CONSTRAINT ck_catalog_part_sha256 CHECK (sha256 ~ '^[0-9a-f]{64}$'),
        CONSTRAINT uq_catalog_upload_parts_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_upload_parts_project FOREIGN KEY(project_id) REFERENCES
    projects (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE TABLE catalog_import_staging (
        import_id VARCHAR(36) NOT NULL,
        upload_id VARCHAR(36) NOT NULL,
        row_number BIGINT NOT NULL,
        source_row_number BIGINT NOT NULL,
        sheet_name VARCHAR(255) DEFAULT '' NOT NULL,
        external_id VARCHAR(255),
        normalized JSONB DEFAULT '{}'::jsonb NOT NULL,
        present_fields JSONB DEFAULT '[]'::jsonb NOT NULL,
        status VARCHAR(20) DEFAULT 'pending' NOT NULL,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_catalog_staging_row UNIQUE (project_id, import_id, row_number),
        CONSTRAINT fk_catalog_staging_upload_import FOREIGN KEY(project_id, import_id,
    upload_id) REFERENCES catalog_upload_sessions (project_id, import_id, id) ON DELETE
    RESTRICT,
        CONSTRAINT ck_catalog_staging_row CHECK (row_number > 0 AND source_row_number > 0),
        CONSTRAINT ck_catalog_staging_status CHECK (status IN
    ('pending','valid','rejected')),
        CONSTRAINT ck_catalog_staging_normalized CHECK (jsonb_typeof(normalized) =
    'object'),
        CONSTRAINT uq_catalog_import_staging_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_import_staging_project FOREIGN KEY(project_id) REFERENCES
    projects (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE INDEX ix_catalog_staging_external ON catalog_import_staging (project_id,
    import_id, external_id)
    """,
    """
    CREATE INDEX ix_catalog_staging_status ON catalog_import_staging (project_id, import_id,
    status)
    """,
    """
    CREATE TABLE catalog_index_operations (
        generation_id VARCHAR(36) NOT NULL,
        operation_key VARCHAR(200) NOT NULL,
        kind VARCHAR(16) NOT NULL,
        source_revision BIGINT NOT NULL,
        index_name VARCHAR(255) NOT NULL,
        request_hash VARCHAR(64) NOT NULL,
        payload JSONB DEFAULT '{}'::jsonb NOT NULL,
        status VARCHAR(20) DEFAULT 'pending' NOT NULL,
        task_uid BIGINT,
        attempts INTEGER DEFAULT '0' NOT NULL,
        error_code VARCHAR(100),
        available_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        completed_at TIMESTAMP WITH TIME ZONE,
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_catalog_index_operation UNIQUE (project_id, generation_id,
    operation_key),
        CONSTRAINT fk_catalog_operation_generation FOREIGN KEY(project_id, generation_id)
    REFERENCES catalog_generations (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT ck_catalog_operation_kind CHECK (kind IN ('upsert','delete','cleanup')),
        CONSTRAINT ck_catalog_operation_status CHECK (status IN
    ('pending','submitting','enqueued','processing','succeeded','failed','ambiguous')),
        CONSTRAINT ck_catalog_operation_task CHECK (task_uid IS NULL OR task_uid >= 0),
        CONSTRAINT ck_catalog_operation_counts CHECK (attempts >= 0 AND source_revision >
    0),
        CONSTRAINT ck_catalog_operation_hash CHECK (request_hash ~ '^[0-9a-f]{64}$'),
        CONSTRAINT ck_catalog_operation_identity CHECK (length(operation_key) > 0 AND
    index_name ~ '^[a-zA-Z0-9_-]+$'),
        CONSTRAINT ck_catalog_operation_receipt CHECK (status NOT IN
    ('enqueued','processing','succeeded') OR task_uid IS NOT NULL),
        CONSTRAINT uq_catalog_index_operations_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_catalog_index_operations_project FOREIGN KEY(project_id) REFERENCES
    projects (id) ON DELETE RESTRICT
    )
    """,
    """
    CREATE INDEX ix_catalog_operations_pending ON catalog_index_operations (project_id,
    status, available_at)
    """,
    """
    ALTER TABLE products DROP CONSTRAINT ck_products_stock
    """,
    """
    ALTER TABLE products ALTER COLUMN stock TYPE NUMERIC(18,4) USING stock::numeric
    """,
    """
    ALTER TABLE products ALTER COLUMN price TYPE NUMERIC(18,4)
    """,
    """
    ALTER TABLE catalog_imports DROP CONSTRAINT ck_catalog_imports_status
    """,
    """
    ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_status CHECK (status IN
    ('draft', 'uploading', 'ready', 'pending', 'processing', 'completed',
    'completed_with_errors', 'failed', 'cancel_requested', 'cancelled'))
    """,
    """
    ALTER TABLE catalog_sources ADD COLUMN revision INTEGER DEFAULT '1' NOT NULL
    """,
    """
    ALTER TABLE catalog_sources ADD CONSTRAINT ck_catalog_sources_revision CHECK (revision >
    0)
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN mode VARCHAR(16) DEFAULT 'snapshot' NOT NULL
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN revision INTEGER DEFAULT '1' NOT NULL
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN manifest JSONB DEFAULT '[]'::jsonb NOT NULL
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN mapping_snapshot JSONB DEFAULT '{}'::jsonb NOT
    NULL
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN statistics JSONB DEFAULT '{}'::jsonb NOT NULL
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN source_as_of TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE catalog_imports ADD COLUMN confirm_empty_snapshot BOOLEAN DEFAULT false NOT
    NULL
    """,
    """
    ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_manifest CHECK
    (jsonb_typeof(manifest) = 'array')
    """,
    """
    ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_mode CHECK (mode IN
    ('patch', 'snapshot'))
    """,
    """
    ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_revision CHECK (revision >
    0)
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN upload_id VARCHAR(36)
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN sheet_name VARCHAR(255)
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN source_row_number INTEGER
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN field_name VARCHAR(100)
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN details JSONB DEFAULT '[]'::jsonb NOT NULL
    """,
    """
    ALTER TABLE catalog_import_errors ADD COLUMN blocks_snapshot BOOLEAN GENERATED ALWAYS AS
    (category = 'completeness-critical') STORED NOT NULL
    """,
    """
    ALTER TABLE catalog_import_errors ADD CONSTRAINT fk_catalog_errors_upload FOREIGN
    KEY(project_id, import_id, upload_id) REFERENCES catalog_upload_sessions (project_id,
    import_id, id) ON DELETE RESTRICT
    """,
    """
    ALTER TABLE products ADD COLUMN description TEXT
    """,
    """
    ALTER TABLE products ADD COLUMN brand VARCHAR(255)
    """,
    """
    ALTER TABLE products ADD COLUMN url TEXT
    """,
    """
    ALTER TABLE products ADD COLUMN images JSONB DEFAULT '[]'::jsonb NOT NULL
    """,
    """
    ALTER TABLE products ADD COLUMN parent_product_id VARCHAR(36)
    """,
    """
    ALTER TABLE products ADD COLUMN min_order_quantity NUMERIC(18, 4)
    """,
    """
    ALTER TABLE products ADD COLUMN package_multiple NUMERIC(18, 4)
    """,
    """
    ALTER TABLE products ADD COLUMN unit VARCHAR(32)
    """,
    """
    ALTER TABLE products ADD COLUMN old_price NUMERIC(18, 4)
    """,
    """
    ALTER TABLE products ADD COLUMN in_stock BOOLEAN
    """,
    """
    ALTER TABLE products ADD COLUMN price_confirmed_at TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN stock_confirmed_at TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN price_source_as_of TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN stock_source_as_of TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN price_valid_until TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN stock_valid_until TIMESTAMP WITH TIME ZONE
    """,
    """
    ALTER TABLE products ADD COLUMN price_import_id VARCHAR(36)
    """,
    """
    ALTER TABLE products ADD COLUMN stock_import_id VARCHAR(36)
    """,
    """
    ALTER TABLE products ADD COLUMN search_text_hash VARCHAR(64)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_images CHECK (jsonb_typeof(images) =
    'array')
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_min_order CHECK (min_order_quantity > 0
    AND min_order_quantity < 'Infinity'::numeric)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_old_price CHECK (old_price >= 0 AND
    old_price < 'Infinity'::numeric)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_package_multiple CHECK (package_multiple
    > 0 AND package_multiple < 'Infinity'::numeric)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_parent_not_self CHECK (parent_product_id
    <> id)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_price CHECK (price >= 0 AND price <
    'Infinity'::numeric)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_stock CHECK (stock >= 0 AND stock <
    'Infinity'::numeric)
    """,
    """
    ALTER TABLE products ADD CONSTRAINT fk_products_parent_project FOREIGN KEY(project_id,
    parent_product_id) REFERENCES products (project_id, id) ON DELETE NO ACTION DEFERRABLE
    INITIALLY IMMEDIATE
    """,
    """
    ALTER TABLE products ADD CONSTRAINT fk_products_price_import FOREIGN KEY(project_id,
    price_import_id) REFERENCES catalog_imports (project_id, id) ON DELETE RESTRICT
    """,
    """
    ALTER TABLE products ADD CONSTRAINT fk_products_stock_import FOREIGN KEY(project_id,
    stock_import_id) REFERENCES catalog_imports (project_id, id) ON DELETE RESTRICT
    """,
    """
    CREATE INDEX ix_products_currency_price ON products (project_id, currency, price)
    """,
    """
    CREATE INDEX ix_products_parent ON products (project_id, parent_product_id)
    """,
    """
    COMMENT ON COLUMN catalog_imports.mode IS 'Legacy rows default to snapshot; public
    import DTO defaults to patch'
    """,
    """
    CREATE FUNCTION prevent_catalog_part_update() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      RAISE EXCEPTION USING ERRCODE = '23514',
        MESSAGE = 'Catalog upload parts are immutable';
    END $$
    """,
    """
    CREATE TRIGGER catalog_upload_part_immutable BEFORE UPDATE ON catalog_upload_parts
    FOR EACH ROW EXECUTE FUNCTION prevent_catalog_part_update()
    """,
)


DOWNGRADE_SQL = (
    """
    DO $$ BEGIN
     IF EXISTS (SELECT 1 FROM catalog_upload_sessions) OR EXISTS (SELECT 1 FROM
    catalog_generations)
        OR EXISTS (SELECT 1 FROM catalog_index_operations)
        OR EXISTS (SELECT 1 FROM catalog_settings) THEN
      RAISE EXCEPTION 'Catalog pipeline state must be explicitly drained before downgrade';
     END IF;
     IF EXISTS (SELECT 1 FROM products WHERE stock <> trunc(stock) OR stock > 2147483647
                OR price <> round(price,2) OR price >= 10000000000) THEN
      RAISE EXCEPTION 'Catalog values cannot be represented by the previous schema';
     END IF;
     IF EXISTS (SELECT 1 FROM catalog_imports WHERE status NOT IN
                ('pending','processing','completed','completed_with_errors','failed')) THEN
      RAISE EXCEPTION 'New catalog import states prevent downgrade';
     END IF;
     IF EXISTS (SELECT 1 FROM products WHERE description IS NOT NULL OR brand IS NOT NULL
         OR url IS NOT NULL OR images <> '[]'::jsonb OR parent_product_id IS NOT NULL
         OR min_order_quantity IS NOT NULL OR package_multiple IS NOT NULL OR unit IS NOT NULL
         OR old_price IS NOT NULL OR in_stock IS NOT NULL OR price_confirmed_at IS NOT NULL
         OR stock_confirmed_at IS NOT NULL OR price_source_as_of IS NOT NULL
         OR stock_source_as_of IS NOT NULL OR price_valid_until IS NOT NULL
         OR stock_valid_until IS NOT NULL OR price_import_id IS NOT NULL
         OR stock_import_id IS NOT NULL OR search_text_hash IS NOT NULL)
         OR EXISTS (SELECT 1 FROM catalog_sources WHERE revision <> 1)
         OR EXISTS (SELECT 1 FROM catalog_imports WHERE mode <> 'snapshot' OR revision <> 1
             OR manifest <> '[]'::jsonb OR mapping_snapshot <> '{}'::jsonb
             OR statistics <> '{}'::jsonb OR source_as_of IS NOT NULL
             OR confirm_empty_snapshot) THEN
      RAISE EXCEPTION 'New catalog metadata prevents lossless downgrade';
     END IF;
     IF EXISTS (SELECT 1 FROM catalog_import_errors WHERE upload_id IS NOT NULL
         OR sheet_name IS NOT NULL OR source_row_number IS NOT NULL
         OR field_name IS NOT NULL OR details <> '[]'::jsonb) THEN
      RAISE EXCEPTION 'Detailed catalog errors prevent lossless downgrade';
     END IF;
     END $$
    """,
    "DROP INDEX ix_products_currency_price",
    """
    ALTER TABLE products DROP COLUMN description CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN brand CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN url CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN images CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN parent_product_id CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN min_order_quantity CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN package_multiple CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN unit CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN old_price CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN in_stock CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN price_confirmed_at CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN stock_confirmed_at CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN price_source_as_of CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN stock_source_as_of CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN price_valid_until CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN stock_valid_until CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN price_import_id CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN stock_import_id CASCADE
    """,
    """
    ALTER TABLE products DROP COLUMN search_text_hash CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN upload_id CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN sheet_name CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN source_row_number CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN field_name CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN details CASCADE
    """,
    """
    ALTER TABLE catalog_import_errors DROP COLUMN blocks_snapshot CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN mode CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN revision CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN manifest CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN mapping_snapshot CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN statistics CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN source_as_of CASCADE
    """,
    """
    ALTER TABLE catalog_imports DROP COLUMN confirm_empty_snapshot CASCADE
    """,
    """
    ALTER TABLE catalog_sources DROP COLUMN revision CASCADE
    """,
    """
    DROP TABLE catalog_index_operations
    """,
    """
    DROP TABLE catalog_import_staging
    """,
    """
    DROP TABLE catalog_upload_parts
    """,
    "DROP FUNCTION prevent_catalog_part_update()",
    """
    DROP TABLE catalog_upload_sessions
    """,
    """
    DROP TABLE catalog_settings
    """,
    """
    DROP TABLE catalog_generations
    """,
    """
    ALTER TABLE products DROP CONSTRAINT ck_products_price
    """,
    """
    ALTER TABLE products DROP CONSTRAINT ck_products_stock
    """,
    """
    ALTER TABLE products ALTER COLUMN price TYPE NUMERIC(12,2)
    """,
    """
    ALTER TABLE products ALTER COLUMN stock TYPE INTEGER USING stock::integer
    """,
    """
    ALTER TABLE products ADD CONSTRAINT ck_products_stock CHECK (stock IS NULL OR stock >=
    0)
    """,
    """
    ALTER TABLE catalog_imports DROP CONSTRAINT ck_catalog_imports_status
    """,
    """
    ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_status CHECK (status IN
    ('pending','processing','completed','completed_with_errors','failed'))
    """,
)


def upgrade() -> None:
    for statement in UPGRADE_SQL:
        op.execute(statement)


def downgrade() -> None:
    for statement in DOWNGRADE_SQL:
        op.execute(statement)
