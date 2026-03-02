# SparkWars 4.0 - Use Case 2: Complete Setup and Execution Guide

## Overview

This submission contains a comprehensive implementation for **SparkWars 4.0 Use Case 2: Energy Grid Analytics Platform**. The solution processes energy grid data through a structured Lakehouse architecture (Bronze → Silver → Gold layers) and computes all 66 required metrics using batch processing with PySpark.

### What This Solution Delivers

- **Complete Data Pipeline**: From raw data generation to final metrics export
- **Lakehouse Architecture**: Bronze (ingestion), Silver (transformation), Gold (analytics)
- **66 Computed Metrics**: Across 10 distinct categories covering all problem requirements
- **End-to-End Validation**: Automatic compliance checking and error detection
- **Executive Dashboard**: High-level risk indicators for business stakeholders
- **Reproducible Results**: Fixed random seed ensures consistent output across runs

### Architecture Overview

```
Data Generation → Bronze Layer → Silver Layer → Gold Layer → Validation → Export
     ↓               ↓             ↓            ↓           ↓          ↓
Python Script    Ingestion    Transformations  Analytics  Compliance  CSV Output
  (seed=42)    Raw Metrics   Quality/CDC/SCD   Business KPIs  Check   (66 metrics)
```

---

## Prerequisites and Environment Setup

### Required Environment
- **Databricks Workspace**: Community Edition (free) or Premium
- **Databricks Runtime**: Version 13.x or higher (recommended: 13.3 LTS or 14.3 LTS)
- **Compute Options**: 
  - **Serverless Compute** (recommended for ease of use)
  - **Interactive Cluster** (single node minimum: i3.xlarge or equivalent)
- **Permissions**: Write access to your user workspace folder
- **Browser**: Chrome, Firefox, Safari, or Edge (latest versions)

### Account Requirements
- Valid Databricks account (free tier acceptable)
- Access to workspace file system
- Ability to create folders and upload files
- Permission to run notebooks and attach compute

### Performance Expectations
- **Total Execution Time**: 2-4 minutes end-to-end
- **Memory Usage**: ~2-3 GB during peak processing
- **Storage Requirements**: ~50 MB for all generated data
- **Concurrent User Support**: Solution tested for single-user execution

---

## Files Included in Submission Package

This submission package contains the following files:

### Core Implementation Files
1. **Sai_Mahendra_02.ipynb** 
   - Primary notebook with complete 66-metric implementation
   - 17 structured cells covering all processing layers
   - Built-in validation and error handling
   - Executive summary dashboard

2. **Sai_Mahendra_02.html** 
   - Static HTML export of the notebook
   - Useful for offline review and documentation
   - Contains all cell outputs and visualizations

3. **Sai_Mahendra_02.py** 
   - Pure Python export of the notebook
   - For advanced users who prefer script execution
   - Contains same logic as notebook version

### Supporting Files
4. **generate_all_data.py** 
   - Official data generation script (unmodified)
   - Creates 8 different data sources with seed=42
   - Generates ~3,200 records for testing

5. **submission_output.csv** 
   - Example output file showing expected format
   - Contains sample of all 66 computed metrics
   - Template for comparison and validation

### Documentation
6. **setup.md** - This comprehensive setup guide
7. **flow.md** - Architecture diagrams (Mermaid syntax)
8. **scene1.md** - Video script for architecture explanation
9. **scene2.md** - Video script for notebook walkthrough

---

## Detailed Installation Steps

### Phase 1: Workspace Setup and File Import

#### Step 1.1: Access Your Databricks Workspace

1. **Open Databricks**:
   - Navigate to your Databricks workspace URL
   - Example: `https://community.cloud.databricks.com/` (for Community Edition)
   - Or your organization's custom URL

2. **Login Verification**:
   - Ensure you can access the main workspace interface
   - Verify you see the sidebar with Workspace, Repos, Data, etc.
   - Confirm your username appears in the top-right corner

3. **Navigation Check**:
   - Click on **Workspace** in the left sidebar
   - Click on **Users** → **[Your Email Address]**
   - Verify you can see your user folder path: `/Workspace/Users/your.email@domain.com/`

#### Step 1.2: Import the Main Notebook

1. **Navigate to Import Function**:
   - In your user folder (`/Workspace/Users/your.email@domain.com/`)
   - Click the **Import** button (usually at the top of the file list)
   - Alternative: Right-click in empty space → **Import**

2. **Upload Notebook File**:
   - Select **File** as import source
   - Click **Browse** and select `Sai_Mahendra_02.ipynb`
   - **Important**: Ensure file extension is `.ipynb`, not `.html` or `.py`
   - Click **Import**

3. **Verify Import Success**:
   - You should see `Sai_Mahendra_02` appear in your file list
   - Click on it to open the notebook
   - Verify you can see 17 cells with proper formatting
   - Check that Cell 1 contains "CONFIGURATION - File Paths Setup"

#### Step 1.3: Create Project Folder Structure

1. **Create Main Project Folder**:
   - Stay in your user directory: `/Workspace/Users/your.email@domain.com/`
   - Right-click in empty space → **Create** → **Folder**
   - Name the folder: `usecase2`
   - **Critical**: Use exact name `usecase2` (all lowercase, no spaces)

2. **Verify Folder Creation**:
   - Your folder structure should now look like:
   ```
   /Workspace/Users/your.email@domain.com/
   ├── Sai_Mahendra_02 (notebook)
   └── usecase2/ (folder)
   ```

3. **Set Folder Permissions** (if in organizational workspace):
   - Right-click on `usecase2` folder → **Permissions**
   - Ensure you have **Can Edit** permissions
   - If using Community Edition, this step is automatic

#### Step 1.4: Upload Required Support Files

1. **Access usecase2 Folder**:
   - Click on the `usecase2` folder to enter it
   - The path should show: `/Workspace/Users/your.email@domain.com/usecase2/`

2. **Upload Data Generation Script**:
   - Click **Import** button while inside `usecase2` folder
   - Select **File**
   - Upload `generate_all_data.py`
   - **Verification**: File should appear as `generate_all_data` with Python icon

3. **Upload Reference Template** (Optional but Recommended):
   - If you have `submission_template_given.csv` from problem statement
   - Upload it to the same `usecase2` folder
   - This serves as a reference for expected output format

### Phase 2: Compute Environment Configuration

#### Step 2.1: Choose Compute Option

**Option A: Serverless Compute (Recommended for Beginners)**
- Automatically managed by Databricks
- No cluster configuration required
- Faster startup time
- Cost-effective for small workloads
- **How to Enable**: Simply run any cell, serverless will auto-attach

**Option B: Interactive Cluster (For Advanced Users)**
- More control over resource allocation
- Better for debugging and development
- **Minimum Specifications**:
  - **Single Node**: i3.xlarge (4 cores, 30.5 GB RAM)
  - **Multi-Node**: Driver + 1 Worker with same specs
- **Recommended Runtime**: DBR 13.3 LTS or 14.3 LTS

#### Step 2.2: Cluster Setup (If Using Interactive Cluster)

1. **Create New Cluster**:
   - Go to **Compute** in left sidebar
   - Click **Create Cluster**
   - **Cluster Name**: `SparkWars-UseCase2`
   - **Cluster Mode**: Standard
   - **Databricks Runtime Version**: 13.3 LTS (includes Apache Spark 3.4.1, Scala 2.12)

2. **Configure Cluster Resources**:
   - **Worker Type**: i3.xlarge (4 cores, 30.5 GB memory)
   - **Driver Type**: Same as worker
   - **Workers**: 0 (for single-node) or 1 (for multi-node)
   - **Auto Termination**: 20 minutes (to save costs)

3. **Start Cluster and Wait**:
   - Click **Create Cluster**
   - Wait for status to change from "Pending" → "Running"
   - This typically takes 3-5 minutes for first startup

---

## Configuration and Setup

### Phase 3: Notebook Configuration

#### Step 3.1: Open and Attach Notebook

1. **Open Main Notebook**:
   - Navigate back to `/Workspace/Users/your.email@domain.com/`
   - Click on `Sai_Mahendra_02` to open the notebook

2. **Attach Compute**:
   - **For Serverless**: Click dropdown at top → Select "Serverless"
   - **For Interactive Cluster**: Click dropdown → Select your created cluster
   - Wait until status shows "Connected" or "Running"

#### Step 3.2: Critical Configuration Updates

1. **Locate Configuration Cell**:
   - Navigate to **Cell 1**: "CONFIGURATION - File Paths Setup"
   - This cell contains all path configurations for the entire pipeline

2. **Update USERNAME Variable**:
   ```python
   # FIND THIS LINE (around line 5):
   USERNAME = "sai.mahendra@example.com"  # CHANGE THIS
   
   # REPLACE WITH YOUR ACTUAL DATABRICKS USERNAME:
   USERNAME = "your.actual.email@domain.com"
   ```

3. **Verify Other Configuration Variables**:
   ```python
   PROJECT_FOLDER = "usecase2"  # Should match your folder name
   BASE_PATH = f"/Workspace/Users/{USERNAME}/{PROJECT_FOLDER}"
   DATA_SOURCES_PATH = f"{BASE_PATH}/data_sources"
   ```

4. **Save Configuration Changes**:
   - Press `Ctrl+S` (Windows) or `Cmd+S` (Mac)
   - Or use **File** → **Save**

#### Step 3.3: Test Configuration

1. **Execute Configuration Cell**:
   - Click on Cell 1
   - Press `Shift+Enter` or click **Run Cell**
   - **Expected Output**:
   ```
   ================================
   CONFIGURATION SUMMARY
   ================================
   Username: your.actual.email@domain.com
   Project Folder: usecase2
   Base Path: /Workspace/Users/your.actual.email@domain.com/usecase2
   Data Sources Path: /Workspace/Users/your.actual.email@domain.com/usecase2/data_sources
   ================================
   Configuration loaded successfully!
   ```

2. **Troubleshoot Configuration Issues**:
   - **Error: "Invalid username format"**: Ensure username matches your Databricks login email exactly
   - **Error: "Path not accessible"**: Check that `usecase2` folder exists and has correct permissions
   - **No output**: Ensure compute is properly attached and cell execution completed

---

## Step-by-Step Execution Guide

### Phase 4: Data Generation and Processing

#### Step 4.1: Generate Source Data

1. **Navigate to Cell 2**: "DATA GENERATION - Run Official Script"

2. **Understanding What This Cell Does**:
   - Executes the official `generate_all_data.py` script
   - Uses fixed seed=42 for reproducible results
   - Creates 8 different data sources in various formats
   - Generates approximately 3,228 total records

3. **Execute Data Generation**:
   - Click on Cell 2
   - Press `Shift+Enter`
   - **Execution Time**: ~30-45 seconds

4. **Monitor Progress Output**:
   ```
   Generating Smart Meter readings data...
   Generated 2000 smart meter readings
   
   Generating Substation IOT sensor data...
   Generated 500 substation sensor readings
   
   Generating Billing CDC data...
   Generated 200 billing records with CDC operations
   
   [... continues for all data sources ...]
   
   DATA GENERATION COMPLETED SUCCESSFULLY
   Total files created: 8 data sources
   ```

5. **Verify Data Generation Success**:
   - Check that output shows "DATA GENERATION COMPLETED SUCCESSFULLY"
   - Verify creation of `data_sources` folder in your workspace
   - Confirm 6-8 subfolders were created under `data_sources/`

#### Step 4.2: Bronze Layer - Data Ingestion and Basic Metrics

1. **Navigate to Cell 3**: "BRONZE LAYER - Data Loading and Ingestion Metrics"

2. **What This Layer Accomplishes**:
   - Loads all generated files into Spark DataFrames
   - Validates successful data ingestion
   - Computes first 10 metrics (B01-B10)
   - Establishes foundation for Silver layer processing

3. **Execute Bronze Layer**:
   - Click on Cell 3, press `Shift+Enter`
   - **Expected Output**:
   ```
   =====================================
   BRONZE LAYER - DATA LOADING SUMMARY
   =====================================
   Smart Meter Data: 2,000 records loaded
   Substation IOT: 500 records loaded
   Billing CDC: 200 records loaded
   [... continues for all datasets ...]
   
   BRONZE METRICS COMPUTED (B01-B10):
   B01 - Total Smart Meter Records: 2000.0000
   B02 - Unique Meter IDs: 1500.0000
   [... continues for all 10 metrics ...]
   ```

4. **Verify Bronze Layer Success**:
   - All datasets should show positive record counts
   - All 10 Bronze metrics (B01-B10) should have numeric values
   - No error messages should appear

#### Step 4.3: Silver Layer - Data Quality and Transformations

**Cell 4: Data Quality Metrics (DQ01-DQ10)**

1. **Purpose**: Identify data anomalies and quality issues
2. **Execute and Verify**:
   ```
   DATA QUALITY ANALYSIS COMPLETED (DQ01-DQ10):
   DQ01 - Smart Meters with Anomalies: 45.0000
   DQ02 - Voltage Out of Range: 23.0000
   [... continues for all DQ metrics ...]
   ```

**Cell 5: CDC Processing (CDC01-CDC06)**

1. **Purpose**: Process Change Data Capture operations
2. **What It Does**: Handles INSERT (2), UPDATE (4), DELETE (1) operations
3. **Expected Output**:
   ```
   CDC PROCESSING COMPLETED (CDC01-CDC06):
   CDC01 - Total CDC Operations: 200.0000
   CDC02 - Insert Operations: 120.0000
   CDC03 - Update Operations: 60.0000
   CDC04 - Delete Operations: 20.0000
   [... continues ...]
   ```

**Cell 6: SCD Type 2 Implementation (SCD01-SCD06)**

1. **Purpose**: Handle slowly changing dimensions for transformer data
2. **Process**: Maintains historical versions of transformer configurations
3. **Monitor for**: Proper version tracking and customer impact metrics

**Cell 7: Schema Evolution (SE01-SE04)**

1. **Purpose**: Handle schema changes in renewable energy files
2. **Process**: Merges different file schemas dynamically
3. **Expected**: Successful schema adaptation without data loss

#### Step 4.4: Gold Layer - Business Analytics

**Cells 8-9: Smart Meter Analytics**
- Computes energy consumption aggregations
- Calculates regional breakdowns
- Generates customer usage patterns

**Cells 10-11: Billing and Revenue Analytics**
- Processes billing amounts and payment methods
- Implements fraud detection algorithms
- Calculates revenue metrics by region

**Cell 12: Renewable Energy Analytics**
- Analyzes production by plant type (Solar, Wind, Hydro)
- Calculates grid injection vs. local consumption
- Tracks renewable energy efficiency

**Cell 13: Predictive Maintenance Analytics**
- Processes transformer health scores
- Analyzes maintenance task completion
- Identifies high-risk equipment

**Cell 14: Monitoring and Alarms**
- Processes substation alarm data
- Categorizes alarm types (Overheat, Overload, Gas, Breaker)
- Calculates grid stability indicators

---

## Validation and Export Process

### Phase 5: Final Processing and Validation

#### Step 5.1: Metric Collection and Export (Cell 15)

1. **What This Cell Does**:
   - Collects all 66 computed metrics
   - Formats them according to submission template
   - Exports to `submission_output.csv`

2. **Expected Output**:
   ```
   =========================================
   METRIC COLLECTION AND EXPORT SUMMARY
   =========================================
   Total Metrics Collected: 66
   Sections Processed: 10
   Export Format: CSV
   File Location: /Workspace/Users/your.email@domain.com/usecase2/submission_output.csv
   
   EXPORT COMPLETED SUCCESSFULLY
   ```

#### Step 5.2: Comprehensive Validation (Cell 16)

This is the most critical cell for submission success.

1. **Validation Process**:
   - Verifies exactly 66 metrics computed
   - Checks all required task IDs present
   - Validates numeric format and precision
   - Ensures no missing or extra metrics

2. **Success Output**:
   ```
   ================================================
   SUBMISSION VALIDATION REPORT
   ================================================
   
   CHECK Section Count Validation:
     Expected Sections: 10 | Found: 10 | Status: MATCH CHECK
   
   CHECK Metric Count Validation:
     Expected Metrics: 66 | Found: 66 | Status: MATCH CHECK
   
   CHECK Task ID Validation:
     All 66 required task IDs present CHECK
     No extra task IDs found CHECK
   
   CHECK Data Format Validation:
     All values are numeric CHECK
     Precision: 4 decimal places CHECK
     
   ================================================
   SUBMISSION INTEGRITY CHECK: PASSED CHECK
   ================================================
   
   Valid submission exported to: .../submission_output.csv
   ```

3. **Failure Scenarios and Solutions**:

   **Scenario A: Missing Metrics**
   ```
   X Metric Count Validation:
     Expected: 66 | Found: 63 | Status: MISSING METRICS X
   ```
   **Solution**: Re-run cells 3-14 to ensure all metrics computed

   **Scenario B: Extra Metrics**
   ```
   X Metric Count Validation:
     Expected: 66 | Found: 69 | Status: EXTRA METRICS X
   ```
   **Solution**: Check for duplicate metric calculations

   **Scenario C: Invalid Values**
   ```
   X Data Format Validation:
     Non-numeric values detected X
   ```
   **Solution**: Check for NULL or string values in metric calculations

#### Step 5.3: Executive Risk Dashboard (Cell 17)

1. **Purpose**: Provides business-level summary of grid risks
2. **Expected Output**:
   ```
   =========================================
   ENERGY GRID RISK DASHBOARD
   =========================================
   
   FINANCIAL IMPACT
   Total Billing Fraud Amount: $45,230.25
   
   OPERATIONAL RISKS
   Overheating Transformer Incidents: 8
   Breaker Trip Events: 12
   
   RENEWABLE ENERGY
   Curtailment Impact: $15,420.50
   
   MAINTENANCE ALERTS
   Transformers > 25 Years: 15
   High-Severity Cases: 6
   ```

---

## Output Files and Verification

### Understanding Generated Files

After successful execution, your `usecase2` folder will contain:

#### Primary Outputs
1. **submission_output.csv**
   - **Format**: 3 columns (task_id, metric_name, submitted_value)
   - **Size**: 67 lines (1 header + 66 metrics)
   - **Precision**: All numeric values rounded to 4 decimal places
   - **Encoding**: UTF-8
   - **Status**: Ready for submission

#### Auto-Generated Data (From Cell 2)
2. **data_sources/** folder structure:
   ```
   data_sources/
   ├── smart_meter_kafka/
   │   └── part-00000.json
   ├── substation_iot/
   │   └── sensor_data.json
   ├── billing_cdc/
   │   └── billing_cdc.csv
   ├── maintenance_csv/
   │   └── maintenance_logs.csv
   ├── transformer_parquet/
   │   └── transformers.parquet
   ├── customer_master/
   │   └── customers.csv
   ├── renewable_autoloader/
   │   ├── solar_production_2024.csv
   │   ├── wind_production_2024.csv
   │   └── hydro_production_2024.csv
   └── substation_monitoring/
       └── alarms.json
   ```

#### Debug Files (Only if validation fails)
3. **out_sub_invalid_submission.csv**
   - Created only when validation fails
   - Contains metrics that were computed for debugging
   - **Action Required**: Fix validation issues and re-run

### File Verification Checklist

Before submitting, verify these file properties:

#### submission_output.csv Verification
- [ ] **File Exists**: Located in `/Workspace/Users/your.email@domain.com/usecase2/`
- [ ] **Correct Size**: Exactly 67 lines (1 header + 66 data lines)
- [ ] **Header Format**: First line is "task_id,metric_name,submitted_value"
- [ ] **Task ID Format**: All task IDs follow pattern like "B01", "DQ05", "GL01_TOTAL", etc.
- [ ] **Numeric Values**: All values in column 3 are numeric (no text or NULL)
- [ ] **Precision**: All values have exactly 4 decimal places (e.g., "1234.5678")
- [ ] **No Extra Commas**: No trailing commas or formatting issues

#### Quick File Content Check
1. **Open submission_output.csv**:
   - In Databricks: Navigate to file and click to view
   - Or download and open in Excel/text editor

2. **Verify Sample Content**:
   ```csv
   task_id,metric_name,submitted_value
   B01,Total Smart Meter Records,2000.0000
   B02,Unique Meter IDs,1500.0000
   DQ01,Smart Meters with Anomalies,45.0000
   ...
   MON02,Breaker Trip Events,12.0000
   ```

3. **Check for Common Issues**:
   - No blank lines between data rows
   - No special characters or encoding issues
   - All metric values are reasonable (not NaN, Infinity, or negative where unexpected)

---

## Comprehensive Troubleshooting Guide

### Environment and Setup Issues

#### Issue 1: "Cannot import notebook - invalid format"
**Symptoms**: Import fails with format error
**Causes**:
- Uploaded wrong file (HTML instead of IPYNB)
- File corruption during download
- Browser compatibility issues

**Solutions**:
1. Verify file extension is `.ipynb`
2. Re-download notebook from original source
3. Try different browser
4. Check file size - should be ~100-200KB

#### Issue 2: "Folder creation failed - permission denied"
**Symptoms**: Cannot create usecase2 folder
**Causes**:
- Insufficient workspace permissions
- Organizational policy restrictions
- Path already exists with different permissions

**Solutions**:
1. Contact workspace administrator for permissions
2. Try creating folder with different name, update configuration accordingly
3. Use existing folder if available

#### Issue 3: "Compute attachment failed"
**Symptoms**: Cannot attach serverless or cluster to notebook
**Causes**:
- Workspace limits exceeded
- Account permissions insufficient
- Databricks service issues

**Solutions**:
1. Try serverless compute first (easier)
2. Create smaller cluster configuration
3. Wait and retry - may be temporary service issue
4. Contact Databricks support for account issues

### Configuration and Path Issues

#### Issue 4: "NameError: name 'DATA_SOURCES_PATH' is not defined"
**Symptoms**: Error in any cell after Cell 1
**Root Cause**: Configuration cell not executed successfully

**Step-by-Step Fix**:
1. Navigate to Cell 1
2. Check USERNAME variable matches your email exactly
3. Execute Cell 1 and wait for "Configuration loaded successfully!"
4. Only then proceed to other cells

#### Issue 5: "FileNotFoundError: generate_all_data.py not found"
**Symptoms**: Cell 2 fails with file not found error
**Root Cause**: Data generation script not in correct location

**Detailed Fix Process**:
1. Check file location: Navigate to `/Workspace/Users/your.email@domain.com/usecase2/`
2. Verify file name is exactly `generate_all_data.py` (case-sensitive)
3. If missing, re-upload file to correct folder
4. If present, check file permissions
5. Re-run Cell 1 to refresh configuration
6. Re-run Cell 2

#### Issue 6: "Path '/Workspace/Users/...' does not exist"
**Symptoms**: Any path-related error in configuration
**Root Cause**: Username mismatch or folder structure incorrect

**Fix Steps**:
1. Verify your username in Databricks (top-right corner)
2. Update Cell 1 USERNAME variable to match exactly
3. Ensure `usecase2` folder exists in your user directory
4. Check folder name spelling (case-sensitive)

### Data Generation and Processing Issues

#### Issue 7: "Data generation script failed"
**Symptoms**: Cell 2 execution stops with Python error
**Common Causes and Fixes**:

**Cause A: Import errors**
```python
ModuleNotFoundError: No module named 'pandas'
```
**Fix**: Use Databricks Runtime 13.x+ which includes all required libraries

**Cause B: Random seed issues**
```python
TypeError: 'NoneType' object cannot be interpreted as an integer
```
**Fix**: Ensure generate_all_data.py is unmodified from original

**Cause C: Path permission issues**
```python
PermissionError: [Errno 13] Permission denied: '/Workspace/Users/...'
```
**Fix**: Check workspace write permissions, try different folder

#### Issue 8: "Bronze layer loading failed"
**Symptoms**: Cell 3 fails to load data
**Diagnostic Steps**:
1. Verify Cell 2 completed successfully
2. Check that `data_sources` folder exists
3. Verify all subfolders contain data files
4. Check file permissions and accessibility

**Common Fixes**:
- Re-run Cell 2 if data generation incomplete
- Restart notebook if memory issues
- Check compute resources sufficient

#### Issue 9: "Inconsistent metric values"
**Symptoms**: Metrics differ from expected values
**Root Causes**:
- Data generated with different seed
- Modified data generation script
- Incomplete data loading
- Cell execution out of order

**Fix Process**:
1. Delete entire `data_sources` folder
2. Re-run Cell 2 with fresh data generation
3. Re-run all subsequent cells in order
4. Verify seed=42 used in data generation

### Validation and Export Issues

#### Issue 10: "Validation failed - missing metrics"
**Symptoms**: Cell 16 shows less than 66 metrics
**Diagnostic Process**:
1. Check which sections have missing metrics
2. Identify specific task IDs not computed
3. Trace back to source cell that should compute those metrics

**Section-by-Section Fixes**:
- **Bronze (B01-B10)**: Re-run Cell 4
- **Data Quality (DQ01-DQ10)**: Re-run Cell 5
- **CDC (CDC01-CDC06)**: Re-run Cell 6
- **SCD (SCD01-SCD06)**: Re-run Cell 7
- **Schema Evolution (SE01-SE04)**: Re-run Cell 8
- **Gold Analytics**: Re-run Cells 9-14

#### Issue 11: "Export file not created"
**Symptoms**: submission_output.csv missing after Cell 15
**Diagnostic Steps**:
1. Check Cell 15 execution completed without errors
2. Verify path permissions for file creation
3. Check disk space availability

**Fix Process**:
1. Re-run Cell 15
2. If still fails, check error messages carefully
3. Try manual export with different filename
4. Contact workspace administrator for permission issues

#### Issue 12: "Invalid CSV format"
**Symptoms**: CSV file created but has formatting issues
**Common Problems and Fixes**:

**Problem A: Extra columns or headers**
```csv
task_id,metric_name,submitted_value,extra_column
```
**Fix**: Check export logic in Cell 15, remove any extra columns

**Problem B: Inconsistent decimal precision**
```csv
B01,Total Records,2000.00  ← Should be 2000.0000
```
**Fix**: Verify rounding logic applies 4 decimal places consistently

**Problem C: Non-numeric values**
```csv
DQ01,Anomalies,"null"  ← Should be numeric
```
**Fix**: Check for NULL handling in metric calculation logic

### Performance and Resource Issues

#### Issue 13: "Cluster terminated during execution"
**Symptoms**: Notebook stops with cluster termination message
**Causes**:
- Auto-termination timeout reached
- Resource limits exceeded
- Cluster instability

**Prevention and Fixes**:
1. Use serverless compute (more stable)
2. Increase cluster auto-termination timeout
3. Execute cells in smaller batches
4. Monitor memory usage during execution

#### Issue 14: "Cell execution too slow"
**Symptoms**: Individual cells take >5 minutes
**Optimization Steps**:
1. Restart notebook and clear all outputs
2. Use smaller cluster if using interactive compute
3. Check data size - may need optimization for larger datasets
4. Execute during off-peak hours

#### Issue 15: "Memory errors or OutOfMemory exceptions"
**Symptoms**: Spark executor memory errors
**Solutions**:
1. Restart cluster to clear memory
2. Use larger instance types
3. Enable dynamic allocation if using interactive cluster
4. Process data in smaller chunks

### Data Quality and Logic Issues

#### Issue 16: "Metrics have unexpected values"
**Symptoms**: Values seem unrealistic or inconsistent
**Validation Process**:
1. Check input data quality and completeness
2. Verify business logic implementation
3. Compare intermediate results with expectations
4. Review calculation formulas

**Common Value Issues**:
- **Negative values where unexpected**: Check for proper filtering
- **Extremely large values**: May indicate aggregation errors
- **Zero values**: Could indicate missing data or incorrect joins
- **Identical values**: May suggest lack of variation in generated data

#### Issue 17: "Fraud detection metrics show no fraud"
**Symptoms**: All fraud-related metrics return 0
**Expected Behavior**: This may be correct if generated data has no fraud patterns
**Verification**: Check billing amounts and patterns in generated data

---

## Expected Results and Benchmarks

### Execution Time Benchmarks

**By Compute Type**:
- **Serverless Compute**: 3-4 minutes total
- **Single Node (i3.xlarge)**: 2-3 minutes total
- **Multi-Node (2x i3.xlarge)**: 1.5-2.5 minutes total

**By Processing Phase**:
1. **Configuration (Cell 1)**: <1 second
2. **Data Generation (Cell 2)**: 30-45 seconds
3. **Bronze Layer (Cell 3)**: 10-15 seconds
4. **Silver Layer (Cells 4-8)**: 60-90 seconds
5. **Gold Layer (Cells 9-14)**: 45-60 seconds
6. **Export & Validation (Cells 15-16)**: 5-10 seconds
7. **Executive Summary (Cell 17)**: <1 second

### Data Volume Benchmarks

**Generated Data Sizes**:
- **Smart Meter**: 2,000 records (~500KB)
- **Substation IOT**: 500 records (~150KB)
- **Billing CDC**: 200 records (~50KB)
- **Maintenance**: 150 records (~30KB)
- **Transformers**: 100 records (~40KB)
- **Customers**: 1,500 records (~200KB)
- **Renewable**: 728 records (~80KB)
- **Monitoring**: 250 records (~60KB)

**Total Storage**: ~1.1MB for all generated data

### Metric Value Ranges (Typical)

**Bronze Metrics (B01-B10)**:
- Record counts: 100-2,000 per dataset
- Unique IDs: 80-90% of total records

**Data Quality (DQ01-DQ10)**:
- Anomaly percentages: 2-5% of data
- Out-of-range values: 1-3% of data

**Business Analytics**:
- Total energy consumption: 50,000-100,000 kWh
- Total revenue: $100,000-500,000
- Renewable production: 10,000-30,000 kWh

---

## Success Criteria and Final Verification

### Pre-Submission Checklist

Before considering your solution complete, verify all items:

#### Environment Setup
- [ ] Databricks workspace accessible
- [ ] Notebook imported successfully
- [ ] Project folder structure created
- [ ] All support files uploaded
- [ ] Compute environment functioning

#### Configuration
- [ ] Cell 1 executed with correct USERNAME
- [ ] Configuration summary displayed correctly
- [ ] All paths resolve properly
- [ ] No configuration errors

#### Data Processing
- [ ] Cell 2 generated all data sources successfully
- [ ] All Bronze layer metrics (B01-B10) computed
- [ ] All Silver layer transformations completed
- [ ] All Gold layer analytics generated
- [ ] No execution errors in any processing cell

#### Validation and Export
- [ ] Cell 16 shows "SUBMISSION INTEGRITY CHECK: PASSED"
- [ ] Exactly 66 metrics computed
- [ ] All task IDs present and correct
- [ ] submission_output.csv created successfully
- [ ] File format matches template exactly

#### Quality Assurance
- [ ] Executive summary displays properly
- [ ] All metric values are reasonable
- [ ] No NULL or invalid values
- [ ] Decimal precision consistent (4 places)
- [ ] File ready for submission

### Final Submission Verification

1. **Download Output File**:
   - Navigate to submission_output.csv in your workspace
   - Download to local machine for final review

2. **Content Verification**:
   - Open in Excel or text editor
   - Verify 67 lines total (1 header + 66 metrics)
   - Check random sample of values for reasonableness
   - Ensure no formatting issues

3. **Submission Readiness**:
   - File size should be ~4-6KB
   - All metrics have numeric values
   - Task IDs follow correct naming convention
   - Ready to upload to submission platform

---

## Support and Additional Resources

### Getting Help

If you encounter issues not covered in this guide:

1. **Check Error Messages Carefully**: Often contain specific guidance
2. **Review Cell Outputs**: Look for warnings or intermediate errors
3. **Verify Prerequisites**: Ensure all setup steps completed
4. **Try Minimal Reproduction**: Run cells individually to isolate issues

### Additional Documentation

- **flow.md**: Detailed architecture diagrams and data flow
- **scene1.md**: Architecture explanation script
- **scene2.md**: Notebook walkthrough script
- **Databricks Documentation**: [docs.databricks.com](https://docs.databricks.com)

### Contact Information

For technical issues or questions about this implementation:
- Review troubleshooting section thoroughly
- Check Databricks community forums
- Verify against official problem statement requirements

---

## Conclusion

This comprehensive setup guide provides everything needed to successfully execute the SparkWars 4.0 Use Case 2 solution. The implementation focuses on:

- **Reliability**: Robust error handling and validation
- **Reproducibility**: Fixed random seed and deterministic processing
- **Compliance**: Exact adherence to submission requirements
- **Clarity**: Well-documented code with clear business logic

Follow this guide step-by-step, and you should achieve successful execution with all 66 metrics computed accurately and exported in the correct format.

**Remember**: The key to success is careful attention to configuration details and systematic execution of all cells in the prescribed order.

---

**End of Comprehensive Setup Guide**
