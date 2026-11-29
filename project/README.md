# Football Stats & Historical Weather Data

## 1. Project Overview and Data Sources

This project explores data relationships between football stats and historical weather data using a data engineering pipeline. The goal is to investigate how playstyle and refereeing decisions vary across different weather conditions, and wether some stadiums are more exposed for specific weater conditions. 

### Data Sources

Statsbomb is our data source for football stats, while Meteostat is used for historical weather data. In addition, geocoding is used to get coordinates of stadiums arent present in cache.

#### Statsbomb (football data)

[Statsbomb Open Source Data](https://github.com/hudl/open-data/tree/master) - football data containing matches, events, and competitions.

The Statsbomb datataset needs to be downloaded and placed at the same directory level as the project folder. The directory structure should look like this: 

![File Structure](images/filstruktur.png)

#### Meteostat (weather data)

[MeteoStat](https://meteostat.net/) - hourly historical weather data


#### Geocoding (stadium coordinates retrieval)

[Nominatim](https://nominatim.org/) - used through the geopy library to retrieve stadium coordinates of stadiums not in cache

## 2. Architecture

### General Architecture

The project is built around using Apache Spark, which allows us to process millions of rows of data in a effective way. Spark provides a distributed environment with optimized operations, as well as lazy evaluation, enabling us to effectively work with large amounts of data.

Medallion Architecture is the core of this project. We have three separate layers; bronze, silver, and gold. Each layer has its own responsibility, and provides the data for the next layer. The pipeline we have implemented runs through each layer, and uses the data from the previous. To improve storage and processing efficiency, we store all the data as parquet files. Parquet uses columnar storage, meaning it allows spark to only read the required columns through column pruning. 

Here is the general architecture of this project: 

![General Architecture](images/architecture.png)

#### Bronze Layer

The bronze layer handles ingestion of the JSON files from the Statsbomb data source. Explicit schemas are defined to avoid schema inferance and to ensure consistent data types. We also add some metadata for the ingestion, such as ingest_date and ingest_time. This can be useful to easily keep track of when the data was ingested. 

The bronze layer ingests all available competitions in the Statsbomb dataset. The data is filtered to only La Liga in the silver layer, allowing the pipeline to later extend to other leagues as well in the future. 

In addition, the bronze layer retrieves weather data from Meteostat using specific stadium coordinates and match dates. Nominatim is used to retrieve coordinates for stadiums that is not already present in the stadium coordinate cache. We check the closest weather station to a stadium for available weather data. If no data is available, we check the two other nearest stations and use the first station that contains weather data.

Weather caching allows the bronze layer to avoid retrieving previously collected weather data from Meteostat every time the pipeline runs.

Lastly, all of the storage of raw data is in parquet format

#### Silver Layer

In the silver layer we begin by filtering the bronze data to only data related to La Liga. This was mainly down to this league containing the most data in the Statsbomb data source. 

The data is ran through data quality checks, such as missing values and duplicates, both before and after cleaning. There is also validation of both matches, events and weather observations, to ensure data of a certain quality. 

If duplicates are found or data doesnt pass validations, the data is quarantined. No data is deleted. In stead the data should be stored in a separate location than from the clean data, so that it later can be inspected.

Missing values are also handled. Data that is NaN is converted to NULL, while rows missing mandatory values, such as match_id is quarantined.

The data is then transformed and structured in a way which makes it easier to work with. We only select the relevant columns, while we also rename columns, convert to appropriate data types, and flatten nested data struvtures (stadium.name -> stadium). 

Before aggregating weather observations, timestamps are converted from UTC to local time to make sure that the time aligns with the time that is provided by Statsbomb. 

Aggregations of hourly weather observations to match level is also done. Weather observations during the kick-off interval is used to calculate average temperature, wind speed, and humidity. When it comes to preceptition, it is calculated using observations from 2 hours before kick-off until 2 hours after kick-off. This is done due to the pitch often being still wet if it has been any preception a few hours before kick-off. Relevant weather observations are grouped on match_id, ensuring we have at most one row per match. 

Finally, a left join of football and weather data is done to retain all matches, ensuring we have combined match data with weather data.


#### Gold Layer

In the gold layer, match level and team level stats are created to enable further analysis of football stats under different weather conditions.

Temperature, wind speed, and humidity is divided into categories to more easily cimpare stats across different weather conditions (low, moderate, high, cold, warm).  

These are the main focus areas of the gold layer: 

- Football performance: analysing of how playing style varies accross different weather conditions. 


- Match Outcomes: comparing of match results, goals, shots, and xg in different weather conditions. 


- Referee decisions: comparing of number of cards and fouls during different weather.


- Stadium weather: identifuing of which stadiums are more exposed to specific weather.

12 analytical datasets are produced in total in the gold layer. All of them are stored in parquet. 

## 3. Local Setup and Execution

### Prerequisites

- python 3.11

- git

- linux/wsl

- java 17

### Clone Repositories

First clone our repository:

```git
git clone git@github.com:esoey/group1.git
cd group1
```

Then clone the Statsbomb repository:

```git
git clone git@github.com:hudl/open-data.git
```

The open data directory and project directory should be at the same level in the file structure.

Go into the project directory:

```bash
cd project
```

### Python Environment Setup

Create a virtual environment with python 3.11:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
```

Download the required dependencies:

```bash
pip install -r requirements.txt
```

### Run The Pipeline

To run the complete pipeline run from the project directory: 

```bash
python main.py
```

This will first run bronze layer, before doing silver layer, and then lastly the gold layer. 

All datasets are saved in the data folder.


## 4. Pipeline Outputs

All of the datasets are stored in parquet. They are stored in the following directories:

- data/bronze/

- data/silver/

- data/gold/

### Bronze Datasets

|Dataset|Description|
|------|-----|
|statsbomb/competitions| raw competition and season data |
|statsbomb/matches| raw match data|
|statsbomb/events| raw football events data |
|meteostat| hourly historical weather data |

### Silver Datasets

|Dataset|Description|
|------|-----|
|matches|cleaned la liga matches with weather stats|
|events| cleaned la liga events |
|weather| weather stats aggregated to match level |
|quarantine/events|rejected events|
|quarantine/matches|rejected matches|
|quarantine/weather|rejected weather data|


### Gold Datasets

|Dataset|Description|
|------|-----|
|football_humidity|team performance through different humidity categories|
|football_temperature|team performance through different temperature categories|
|football_wind| team performance through different wind categories |
|match_stats| aggregated football stats per match |
|outcome_humidity| match outcomes through different humidity categories|
|outcome_temperature| match outcomes through different temperature categories |
|outcome_wind| match outcomes through different wind categories |
|referee_humidity| referee stats through different humidity categories |
|referee_temperature| referee stats through different temperature categories |
|referee_wind| referee stats through different wind categories|
|stadium_weather| aggregated weather stats per stadium |
|team_stats| aggregated football stats per team per match |

## 5. Cloud Deployment and Automation

### Cloud Environment

The pipeline is deployed on the JumpVM provided in the labs. Using a self hosted runner the pipeline is ran with github actions.

### Development and Production

We have different environments for development and for production. They both run on the same VM, however they store their generated data seperatly. 

|Environment|Branch|Output Directory|
|-----------|------|----------------|
|Development|dev|/home/ubuntu/football-data/dev/data/|
|Production|main|/home/ubuntu/football-data/prod/data/|

This structure ensures one can test changes in the test structure (dev), without tampering the production data.

### Github Actions

There are two workflows configured:

- dat535-dev.yml: this is the development pipeline. It is triggered when changes are pushed or merged to dev.

- dat535-prod.yml: this is the production pipeline. It is triggered when changes are pushed or merged to main.

Both of the workflows do the following:

1. checkout the code
2. install dependencies
3. update the downloaded statsbomb data if there are any new additions to Statsbomb
4. runs the pipeline
5. makes a summary

### Scheduled and Manuel Execution

The production pipeline is scheduled to run at midnight every monday (UTC). They can also be executed manually in Github Actions in Github.

## 6. Verification and Monitoring

### Pipeline Logging

The pipeline uses python logging and print statements to provide insight into the execution of the pipeline. They provide information such as:

- pipeline execution progress

- records processed

- weather data availability and cache usage

- quality of data both before and after cleaning

- invalid, duplicates, and quarantined records

- successful storage of parquet files

- errors and warnings during run

### Execution Summary

On Github under the specific workflow run, you are able to see a summary of the run. It includes the following:

- the environment
- what branch was ran
- number of runs
- status
- output directory

### Data Quality Verification

Data quality is checked before and after cleaning in silver layer. Duplicates and invalid data are placed in quarantine so they can be inspected at a later time. The generated parquet datasets can be inspected by using the notebooks for the specific layers:

- 01_bronze.ipynb

- 02_silver.ipynb

- 03_gold.ipynb

## 7. Known Limitations

- Football Data Coverage: the Statsbomb open source data has limited data coverage. The number of seasons in the different leagues varies a lot. There is also not consistently all matches for each season. Many seasons only have a few matches. In addition some teams are much more represented than others. 

- Weather Data Availability: the historical weather data is not available for all matches. Sometimes, weather stations doesnt have some historical data. Precipitation data is also extremely low represented and is therefore also excluded from gold analyses. 

- Weather Accuracy: the weather data is retrieved from the first nearby station that has the particular weather data we are trying to retrieve. This can lead to some inaccuracies due to some weather stations perhaps being too far away from the given stadium we are exploring.

- Geocoding: the coordinates retrieved through geocoding might not be accurate and can lead to wrong weather from the wrong place being retrieved. The geocoding service from Nominatim, which we use in this project, also has some limitation to number of requests per minute. The geocoding is therefore a bit slow. In addition, the geocoder may not be able to find coordinates matching stadium name, which can be to several reasons, one of them being that the stadium is a historical stadium (demolished), meaning we may "lose" some stadiums.

- Analytical Limitations: football performances are being impacted by several more factors than just weather, such as hours of sleep, team they are playing against, if the pitch is artificial or real grass, and so on. The analysis therefore provide more insight of patterns, than the specific cause. 

- Pipeline Scalability: currently the pipeline runs on a single VM with limited CPU and memory resources.

### End-To-End Verification

A complete run of the pipelines has successfully been executed both locally and on the VM with both the development and production pipelines resulting in success. The expected Parquet datasets were also successfully generated. 