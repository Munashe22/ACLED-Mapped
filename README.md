# ACLED-Mapped

## Updating Modern Conflict Exposure Estimates

ACLED-Mapped is a scalable spatial analysis of civilian exposure to fatal
armed conflict. The project reproduces and extends the methodology behind
ACLED's Conflict Exposure Calculator by joining geocoded conflict events to
high-resolution population grids.

The initial analysis will focus on the Sahel region and estimate how many
people live within a specified radius of fatal conflict events in each year.
We will also measure how exposure estimates change when the spatial precision
threshold, buffer radius, event type, or population dataset changes.

> **Draft:** This README reflects the project proposal. Scope, geographic
> coverage, and implementation details may be refined as data access and
> computing capacity are confirmed.

## Research question

How much do updated and alternative population layers change estimates of
conflict exposure?

More specifically:

- How many people reside within a selected distance of fatal conflict events
  each year?
- How sensitive are those estimates to event-location precision and buffer
  size?
- How do estimates from WorldPop Global 2 compare with GHS-POP and current
  ACLED exposure figures?

## Data

The planned analysis uses two primary data sources:

1. **ACLED (Armed Conflict Location & Event Data):** geocoded political
   violence records, filtered primarily to events with at least one reported
   fatality (`fatalities > 0`).
2. **Population rasters:** annual, high-resolution population counts from
   WorldPop Global 2 and GHS-POP (GHS-POP R2023A where available).

The primary event analysis will use ACLED geographic precision codes 1 and 2
to reduce spatial aggregation bias. Precision code 3 will be used as a
sensitivity benchmark.

ACLED and population data may be subject to access, licensing, or
redistribution restrictions. Raw datasets and credentials should not be
committed to this repository. The public project should contain aggregated
results, permitted visualizations, and instructions for obtaining data
directly from the original providers.

## Planned approach

1. Profile the ACLED event data with DuckDB.
2. Filter events by year, fatalities, event characteristics, and geographic
   precision.
3. Gridify events with H3 and perform scalable spatial joins against
   population rasters.
4. Estimate exposure across years, buffer radii, regions, event types, and
   population sources.
5. Compare the results with current ACLED exposure estimates.
6. Report runtime, scaling behavior, raster and region sizes, and sensitivity
   results.

The implementation is expected to use Apache Spark, with geospatial UDFs or
an appropriate distributed geospatial framework such as Apache Sedona,
depending on available cluster capacity.

## Expected outputs

- A reproducible data-processing pipeline.
- Exposure estimates for recent years, including 2023 and 2024 where data
  availability permits.
- An interactive map that can be filtered by year and region.
- Tables comparing exposure estimates across population layers.
- A validation comparison with ACLED's published figures.
- A report on computational scaling and spatial-processing tradeoffs.

## Project team

- Nikhil Patla
- Munshe Mhlanga
- Jeffrey Pinarchick

## Status

Project proposal and initial repository setup. Analysis code, data-access
instructions, and results will be added as the project develops.