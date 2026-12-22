-- Reconstructed Azure SQL schema for the synthetic project data.
IF OBJECT_ID('dbo.device_inspection', 'U') IS NULL
CREATE TABLE dbo.device_inspection (
    inspection_id varchar(32) NOT NULL PRIMARY KEY,
    device_id varchar(32) NOT NULL,
    inspected_at datetime2(3) NOT NULL,
    inspector_id varchar(32) NULL,
    diagnosis_code varchar(64) NULL,
    repairable_flag bit NULL,
    estimated_repair_cost decimal(10,2) NULL,
    inspection_notes varchar(500) NULL,
    updated_at datetime2(3) NOT NULL
);
GO
IF OBJECT_ID('dbo.work_order', 'U') IS NULL
CREATE TABLE dbo.work_order (
    work_order_id varchar(32) NOT NULL PRIMARY KEY,
    device_id varchar(32) NOT NULL,
    technician_id varchar(32) NULL,
    work_order_status varchar(32) NULL,
    opened_at datetime2(3) NULL,
    completed_at datetime2(3) NULL,
    repair_cost decimal(10,2) NULL,
    final_outcome varchar(64) NULL,
    updated_at datetime2(3) NOT NULL
);
GO
IF OBJECT_ID('dbo.recovered_part', 'U') IS NULL
CREATE TABLE dbo.recovered_part (
    recovered_part_id varchar(32) NOT NULL PRIMARY KEY,
    device_id varchar(32) NOT NULL,
    work_order_id varchar(32) NOT NULL,
    part_type varchar(100) NULL,
    part_condition varchar(32) NULL,
    material_code varchar(32) NOT NULL,
    quantity int NULL,
    weight_kg decimal(18,6) NOT NULL,
    recovered_at datetime2(3) NULL,
    updated_at datetime2(3) NOT NULL,
    CONSTRAINT FK_recovered_part_work_order FOREIGN KEY (work_order_id)
        REFERENCES dbo.work_order(work_order_id)
);
GO
