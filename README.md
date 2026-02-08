# NYC Congestion Pricing Audit Project

This project analyzes the impact of the Manhattan Congestion Relief Zone Toll using data from the NYC Taxi & Limousine Commission (TLC).

## Prerequisites

1.  **Python 3.10+** (Recommended)
2.  **Java JDK 17** (Required for Spark)
3.  **VS Code** (Recommended)

## Project Structure

-   `pipeline.py`: Main entry point for the data pipeline.
-   `setup_windows_dependencies.py`: Script to download necessary Hadoop binaries for Windows.
-   `install_java_17.py`: Script to download and install a portable JDK 17 locally.
-   `config.py`: Configuration file for paths and settings.
-   `ingestion/`: Modules for scraping and downloading data.
-   `processing/`: Modules for data cleaning and transformation.
-   `analysis/`: Modules for congestion and weather analysis.
-   `dashboard/`: Streamlit dashboard code.
-   `requirements.txt`: Python dependencies.

## Setup Instructions

1.  **Install Python Dependencies:**
    Open a terminal in the `assignment01` directory and run:
    ```bash
    pip install -r requirements.txt
    ```

2.  **Setup Windows Dependencies:**
    Run the setup script to download `winutils.exe` and `hadoop.dll`:
    ```bash
    python setup_windows_dependencies.py
    ```

3.  **Install Portable Java 17:**
    Run this script to download JDK 17 to `assignment01/bin/java_home`:
    ```bash
    python install_java_17.py
    ```
    *Note: This is required if your system Java is too new (e.g., JDK 25).*

## Running the Pipeline

To run the full data pipeline:

1.  Navigate to the `assignment01` directory:
    ```bash
    cd assignment01
    ```

2.  Run the pipeline script:
    ```bash
    python pipeline.py
    ```

## Running the Dashboard

To view the interactive dashboard:

1.  Run the following command from the `assignment01` directory:
    ```bash
    streamlit run dashboard/app.py
    ```
