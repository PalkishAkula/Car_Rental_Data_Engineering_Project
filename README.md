# Car Rental Data Engineering Project

A comprehensive data engineering solution for processing and analyzing car rental sales data using Azure cloud services. This project implements a modern data lakehouse architecture with incremental data processing, transformation pipelines, and analytics capabilities.

---

## 📋 Project Overview

This project demonstrates a complete end-to-end data engineering pipeline that:
- Ingests car rental sales data from multiple sources
- Processes data incrementally using watermark-based change tracking
- Transforms raw data through bronze, silver, and gold layers (medallion architecture)
- Provides business intelligence and analytics capabilities
- Implements data quality checks and error handling

### Key Technologies
- **Azure Data Factory** - Orchestration and data pipeline management
- **Azure Databricks** - Distributed data processing and transformation
- **Azure SQL Database** - Source data storage
- **Azure Data Lake Storage** - Centralized data storage
- **Parquet Format** - Efficient columnar data storage
- **Delta Lake** - ACID transactions and data reliability

---

## 📁 Repository Structure

```
Car_Rental_Data_Engineering_Project/
├── input data/                          # Source data files
│   ├── SalesData.csv                   # Initial full sales dataset
│   └── IncrementalSales.csv            # Incremental sales updates
│
├── output files/                        # Processed output datasets
│   ├── gold_fact_sales.csv             # Final analytics-ready tables
│   └── gold_fact_sales (1-4).csv       # Additional processed outputs
│
├── Data Factory/                        # Azure Data Factory configurations
│   ├── datapipeline/                   # ETL pipeline definitions
│   │   ├── source_prep.json            # Initial data source loading pipeline
│   │   ├── incremental_pipeline.json   # Incremental data processing pipeline
│   │   ├── source_prep.png             # Pipeline visualization
│   │   └── incremental_pipeline.png    # Pipeline diagram
│   │
│   ├── dataset/                        # Data source configurations
│   │   ├── bronze_ds                   # Raw data landing zone
│   │   ├── github_ds.json              # GitHub data source connection
│   │   ├── sqlDB.json                  # SQL Database connection config
│   │   └── *.png                       # Configuration diagrams
│   │
│   └── linkedservice/                  # Cloud service connections
│       ├── AzureSqlDatabase1.json      # SQL Database linked service
│       ├── datalake_ls.json            # Data Lake Storage linked service
│       ├── github_ls.json              # GitHub linked service
│       └── *.png                       # Service diagrams
│
├── DataBricks/                          # Databricks notebooks and configs
│   ├── CarsRental.dbc                  # Databricks workspace export
│   ├── CarsRental (1).zip              # Databricks notebook archive
│   ├── CarsRental (2).zip              # Additional Databricks resources
│   ├── cluster.png                     # Cluster configuration
│   ├── schema.png                      # Data schema diagram
│   ├── job.png                         # Job configuration
│   ├── job diagram.png                 # Job execution flow
│   ├── File Structure.png              # Project structure overview
│   ├── dim_dealer.png                  # Dealer dimension visualization
│   ├── incremental data.png            # Incremental processing flow
│   └── report.png                      # Analytics report preview
│
├── Resource Structure.png                # Azure resource architecture diagram
├── SQL database.sql                      # Database schema and stored procedures
└── README.md                            # This file
```

---

## 🗄️ Data Architecture

### Database Schema

**Source Table: `source_cars_data`**
- `Branch_ID` (varchar) - Branch identifier
- `Dealer_ID` (varchar) - Dealer identifier
- `Model_ID` (varchar) - Car model identifier
- `Revenue` (BIGINT) - Sales revenue
- `Units_Sold` (BIGINT) - Number of units sold
- `Date_ID` (varchar) - Transaction date identifier
- `Day` (int) - Day of month
- `Month` (int) - Month of year
- `Year` (int) - Year
- `BranchName` (varchar) - Branch name
- `DealerName` (varchar) - Dealer name

**Watermark Table: `water_table`**
- `last_load` (varchar) - Last successful data load timestamp (incremental load marker)

### Medallion Architecture

The project implements a three-tier data lakehouse approach:

1. **Bronze Layer** (Raw Data)
   - Contains unmodified source data in Parquet format
   - Serves as the single source of truth for raw data
   - Located in Data Lake Storage

2. **Silver Layer** (Cleansed Data)
   - Data quality checks applied
   - Data transformations and standardization
   - Deduplication and validation
   - Processed through Databricks notebooks

3. **Gold Layer** (Analytics-Ready Data)
   - Aggregated and business-logic-applied data
   - Optimized for reporting and analytics
   - Output as CSV files for BI tools
   - Available in `output files/` directory

---

## 🔄 ETL Pipeline Workflows

### 1. Source Preparation Pipeline (`source_prep.json`)

**Purpose:** Load initial full dataset from GitHub to SQL Database

**Activities:**
1. **CopyGitData** - Copies CSV data from GitHub repository
   - Source: HTTP connection to GitHub raw data
   - Sink: Azure SQL Database `source_cars_data` table
   - Data mapping: CSV columns mapped to SQL schema
   - Transform: Type conversions (String → Int64, etc.)

**Trigger:** Manual or scheduled (initial load)

---

### 2. Incremental Pipeline (`incremental_pipeline.json`)

**Purpose:** Process only new/changed data since last load

**Execution Flow:**

```
├── last_load (Lookup)
│   └── Query: SELECT * FROM water_table
│       → Retrieves last successful load timestamp
│
├── current_load (Lookup)
│   └── Query: SELECT MAX(Date_ID) FROM source_cars_data
│       → Gets maximum date in current source
│
├── Copy_increm_data (Copy) - Depends on both lookups
│   ├── Source: Azure SQL Database
│   │   └── Query: SELECT * WHERE Date_ID > last_load AND Date_ID <= current_load
│   ├── Sink: Data Lake (Parquet format)
│   └── Output: Bronze layer parquet files
│
└── WaterMarkUpdate (Stored Procedure) - After successful copy
    └── Executes: updateWatermarkTable @lastload=current_load
        → Updates water_table with new load timestamp
```

**Key Features:**
- **Watermark-based incremental loading** - Tracks last processed date
- **Dependency management** - Activities execute in proper order
- **Error handling** - Retry policies and timeout configurations
- **Type conversion** - Automatic data type conversions during copy
- **Parquet output** - Efficient columnar storage format

---

## 📊 Data Flow

```
GitHub CSV Data
    ↓
[Source Prep Pipeline]
    ↓
Azure SQL Database (source_cars_data)
    ↓
    ├─→ [Lookup: Last Load]
    ├─→ [Lookup: Current Load]
    ↓
[Incremental Pipeline]
    ↓
Azure Data Lake (Bronze Layer - Parquet)
    ↓
[Databricks Transformation]
    ↓
├─→ Silver Layer (Cleansed)
├─→ Gold Layer (Aggregated)
    ↓
Analytics & Reporting (CSV output)
```

---

## 📝 Input Data Structure

### SalesData.csv
- **Size:** ~173 KB
- **Records:** Full historical car rental sales data
- **Columns:** Branch, Dealer, Model, Revenue, Units, Date, Branch Name, Dealer Name, Product Name
- **Date Range:** 2017 onwards
- **Purpose:** Initial full load for data warehouse

### IncrementalSales.csv
- **Size:** ~487 bytes
- **Records:** Recent sales transactions
- **Purpose:** Incremental daily/periodic updates
- **Format:** Same schema as SalesData.csv

---

## 📤 Output Data

The `output files/` directory contains processed analytical datasets:

- **gold_fact_sales.csv** - Main fact table for sales analytics
- **gold_fact_sales (1-4).csv** - Additional processed outputs and incremental runs

These files are ready for:
- Business Intelligence tools (Power BI, Tableau)
- Data analysis and reporting
- Machine learning models
- Executive dashboards

---

## 🚀 Pipeline Execution

### Prerequisites
1. Azure subscription with required services
2. Data Factory instance configured
3. Databricks workspace active
4. Azure SQL Database with schema imported
5. Data Lake Storage configured
6. Linked services connected

### Running the Pipelines

#### Initial Load (Source Prep)
```
1. Trigger: source_prep pipeline
2. Data flows: GitHub → SQL Database
3. Output: source_cars_data table populated
4. Monitoring: Check Data Factory execution status
```

#### Incremental Load (Scheduled)
```
1. Trigger: incremental_pipeline (can be scheduled)
2. Logic:
   - Query last load time from water_table
   - Get latest data timestamp
   - Copy only new records to Bronze layer
   - Update watermark for next run
3. Frequency: Daily/Weekly/On-demand
4. Duration: Minutes (only new data processed)
```

#### Data Transformation (Databricks)
```
1. Notebooks process Bronze layer data
2. Apply business logic and transformations
3. Create Silver and Gold layer outputs
4. Export to CSV for analytics
```

---

## 🔐 Linked Services

### Azure SQL Database (`AzureSqlDatabase1`)
- Connection to source SQL database
- Used for: Initial data source and watermark tracking
- Authentication: Connection string-based

### Data Lake Storage (`datalake_ls`)
- Connection to Azure Data Lake Gen2
- Used for: Bronze, Silver, Gold layer storage
- Authentication: Managed identity or key-based

### GitHub (`github_ls`)
- Connection to GitHub raw content
- Used for: Fetching CSV data files
- Authentication: PAT (Personal Access Token) or HTTP

---

## 📈 Monitoring & Management

### Key Monitoring Points
1. **Data Factory Pipeline Runs** - Check execution status and logs
2. **Watermark Updates** - Verify last_load is progressing
3. **Data Quality** - Monitor row counts and completeness
4. **Performance** - Track pipeline execution duration
5. **Errors** - Review failed activities and retry counts

### Troubleshooting
- Check linked service connectivity
- Verify dataset and pipeline configurations
- Review Azure SQL database logs
- Monitor Databricks job execution
- Validate data Lake storage permissions

---

## 📊 SQL Stored Procedure

**Procedure: `updateWatermarkTable`**

```sql
CREATE PROCEDURE updateWatermarkTable
    @lastload VARCHAR(200)
AS
BEGIN
    BEGIN TRANSACTION;
    UPDATE water_table
    SET last_load = @lastload;
    COMMIT TRANSACTION;
END;
```

**Purpose:** Atomically update the watermark after successful incremental load

---

## 🎯 Use Cases

1. **Sales Analytics** - Analyze car rental sales trends by branch, dealer, and model
2. **Revenue Tracking** - Monitor revenue metrics across time periods
3. **Dealer Performance** - Evaluate dealer and branch performance
4. **Forecasting** - Use historical data for demand forecasting
5. **Real-time Reporting** - Power BI dashboards with latest data

---

## 🔄 Best Practices Implemented

✅ **Incremental Processing** - Only new/changed data is processed  
✅ **Watermark Pattern** - Reliable tracking of processed data  
✅ **Medallion Architecture** - Organized data layers for analytics  
✅ **Error Handling** - Retry policies and transaction management  
✅ **Scalability** - Designed for large-scale data processing  
✅ **Auditability** - Complete pipeline history and logging  
✅ **Efficiency** - Parquet format for storage optimization  

---

## 📚 Additional Resources

- **Resource Structure Diagram** - Visual overview of Azure resources
- **DataBricks Notebooks** - Custom transformation logic
- **Pipeline Visualizations** - PNG diagrams of pipeline flows
- **Cluster Configuration** - Databricks cluster setup details
- **Schema Diagrams** - Database schema visualizations

---

## 👥 Contributing

To extend this project:
1. Modify pipeline configurations in Data Factory
2. Update Databricks notebooks for new transformations
3. Adjust SQL schema if needed
4. Test incremental pipeline with sample data
5. Document changes and configurations

---

## 📝 Notes

- This is a production-ready template for car rental analytics
- Adapt table names and business logic for your specific use case
- Ensure proper security and access controls on cloud resources
- Monitor costs associated with Azure services
- Schedule incremental loads during off-peak hours for optimization

---

## 📄 License

This project is provided as-is for data engineering reference and implementation.

---

**Last Updated:** August 2025  
**Repository:** PalkishAkula/Car_Rental_Data_Engineering_Project  
**Status:** ✅ Production Ready
