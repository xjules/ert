---
marp: true
theme: default
paginate: true
header: "FORCE VibeCode Hackathon 2026"
footer: "Source Grounded Presentation"
style: |
  section {
    background-color: #0d1117;
    color: #e6edf3;
  }
  h1, h2, h3 {
    color: #58a6ff;
  }
  strong {
    color: #f0b72f;
  }
  a {
    color: #79c0ff;
  }
  code, pre {
    background-color: #161b22;
    color: #e6edf3;
  }
  header, footer, section::after {
    color: #8b949e;
  }
---

# FORCE VibeCode Hackathon 2026
### Vibecoding Geoscience on the Norwegian Continental Shelf

---

## Hackathon Overview & Introduction

- **Event:** 4th edition of the FORCE Consortium Hackathon
- **Theme:** Vibecoding geoscience — exploring how domain experts and AI coding agents collaborate
- **Dates:** 18–20 November 2026
- **Venue:** Havtil Conference Centre in Stavanger, Norway
- **Participants:** more than 48 participants

---

## Practicalities

- **Team:** Coordinated by Peter Bormann (ConocoPhillips Norway), Ciprian-Teodor Panaitescu (Equinor), Lukas Mosser (AkerBP), Bjørn Atle Vorland & Majid Hajian (Microsoft Azure/Foundry), Linn Smerud (SODIR / Sokkeldirektoratet), and Matt Hall (Equinor)
  - Official custom beers brewed by P. Bormann served at pre-event

- **Tokens:** 100 USD worth of tokens per participant
- **Data:** public datasets and Sodir open data, plus 2.1 GB of KSAT SAR data
- **Final presentations:** 4-minute presentations with no Q&A

---

## Datasets

- **[Sodir](https://www.sodir.no/) open data:** fields, wellbores, production and survey data from the NCS
- **Text corpus:** public oil & gas documents from Norway, UK and the Netherlands ([Zenodo](https://zenodo.org/records/10775273))
- **Wellbore completion reports:** 4,462 NCS reports, PDF + JSON ([Zenodo](https://doi.org/10.5281/zenodo.24320092))
- **RealPore:** porosity, permeability and rock type from 1,240 Norwegian wells ([Zenodo](https://zenodo.org/records/4723018))
- **FORCE 2020:** well logs and lithofacies from the ML competition ([Zenodo](https://zenodo.org/records/4351156))
- **Adele 3D seismic:** SEG-Y survey from the FORCE 2020 competition ([Zenodo](https://zenodo.org/records/4299758))
- **KSAT:** 2.1 GB of SAR imagery for North Sea oil seep detection

---

## AI / IDE tool - Jack (https://getjack.dev/)

- **Idea:** an agentic harness layer that connects AI coding apps so agents can be used as one working environment rather than isolated tools.
- **Why:** lowers the technical barrier so domain experts without coding background can direct coding agents.
![width:800px](image_jack.png)

---

## Project 1: Rig Schedule Optimizer
- Complex rig scheduling and economics optimization across multiple wells and constraints
![width:900px](image_proj_1.png)

---

## Project 2: 3D Well Optimization

- Integrated 3D well visualization with Equinor's *Everest* library for automated trajectory optimization
![width:800px](image_proj_2.png)

---

## Project 4: Latent Exploration
-  Interactive 3D seismic viewer enabling similarity search, horizon extraction, and positive/negative label filtering
![alt text](image_proj_4.png)

---

## Project 5: Resistivity Inversion for Geosteering (Prize Winner)
- web application for real-time 1.5D electromagnetic resistivity inversion during geosteering, featuring automatic curve QC diagnostics, boundary constraints, and dynamic 3D well views
![alt text](image_proj_5.png)
---

## Project 6: SODIR Open Data Exploration & Video OCR

- Interactive mobile-friendly dashboards for exploring SODIR production data across field timelines. Implemented an OCR pipeline extracting embedded coordinate tracklines from subsea vehicle survey videos
![alt text](image_proj_6.png)

---

## Project 7: WellGraph - OSDU Knowledge Graph & WellCraft

Converted 5,326 Norwegian end-of-well reports into an OSDU-compliant Knowledge Graph accessible via standalone service or MCP agent server
  - WellCraft for analyzing poroperm correlations and well clusters
  - https://wellgraph.happystone-2f8f8670.norwayeast.azurecontainerapps.io/
![width:800px](image_proj_7.png)

---

## Project 8: Semi-Automatic AVO & Lithology Prediction

- **Team:** Jørgen Jacobsen Vaet, Nam Pham, Alexandre Penha [5, 41].
- **Summary:** Developed an automated 2-day AVO workflow utilizing rock physics, seismic ties, and 20,000-realization Monte Carlo simulations [41, 42, 43]. Quantified lithology, porosity, and gas probabilities across 3D seismic volumes [43, 44].

---

## Project 9: Rock Echo
### Analogue Finder, 3D Core Avatar & Rock Games

- **Team:** Frode Aarstad, Zana Pepaj Kajolli, Akram Ourir [5, 45].
- **Summary:** Created a subsurface rock analogue explorer alongside gamified educational tools, including a 3D avatar core handler and a camera-steered "Rock Snake" game where players eat reservoir sand while avoiding seals [45, 47, 48, 49].

---

## Project 10: MEGA2
### Closed-Loop 4D Seismic History Match Assistant

- **Team:** Alexander Kovalevich, Abdul Saboor Khan [5, 50].
- **Summary:** Built an AI-driven browser workflow using the open-source OPM Flow simulator and ESMDA algorithm [51, 52]. Automated sensitivity runs and parameter updates to match 4D seismic fronts and production data in under 25 minutes [51, 52, 53, 54].

---

## Project 11: Reservoir Dogs
### Well Intelligence & Evidence Notebook

- **Team:** Varun Sharman, Ashay Singh [5, 55].
- **Summary:** Created *Well Intelligence*, cross-referencing DISKOS, REALPORT, FORCE 2020, and SODIR datasets to detect depth reference discrepancies and unit mismatches [55, 56, 57]. Delivered an evidence notebook for resolving data gaps [58].

---

## Project 12: Truebore
### AI Search & Verification Across 60 Years of Wells

- **Team:** Nikita Alexeev [5, 60].
- **Summary:** Built a platform indexing 1,970 Norwegian exploration wells (~150,000 OCR pages) [60, 61]. Uses sentence-level AI decision matching to highlight historical discrepancies, side-by-side well comparisons, and direct document source citations [60, 61, 62].

---

## Project 13: Well Modelled Benchmark
### ML Gap-Filling & Curve Prediction Benchmark

- **Team:** Erling Hugo Jensen, Dmitry Rudshin, Vetle Nevland, Karl Simpson [5, 63, 64].
- **Summary:** Benchmarked machine learning models (gradient boosting, linear regression, tabular time-series) across 120 FORCE dataset wells to predict missing wireline curves (shear sonic, density, porosity) and fill log data gaps [64, 65, 66, 67].

---

## Project 14: Bias Busters Decision Modelers
### Reference Class Forecasting for Field Development

- **Team:** Eric Nesvold, Mathias Chakib Bellout [5, 68, 70].
- **Summary:** Scraped Norwegian Shelf historical data to show systemic overconfidence in pre-drill volume estimates [69, 70]. Deployed multi-agent Reference Class Forecasting (RCF) to calibrate uncertainty ranges and optimize field decision planning [70, 71, 72].

---

## Project 15: WellcatGame
### Historical Drill-or-Drop Wildcat Decision Game

- **Team:** Hoang Nguyen, Frank Haugen [5, 73].
- **Summary:** Built a decision-making game using data from 10 real Norwegian wildcat wells [73, 74]. Players manage budgets, purchase seismic/analog information, assess probabilities, and choose whether to drill or drop before revealing true outcomes [73, 74, 75, 76].

---

## Project 16: Team Underpressure
### Pore-Pressure & Fracture-Gradient Sensitivity

- **Team:** Stefan Catalin Craciun, Ashley Russell, Aashish Karki, Victor Escobar [5, 78].
- **Summary:** Developed an agentic visualization tool extracting well report data, mud weights, and leak-off tests to construct pore-pressure and fracture-gradient profiles with clear uncertainty ranges for safer well design [78, 79, 80, 81].

---

## Project 17: Team Volcano
### Seep Hunter: 11-Year Satellite SAR Oil Seep Detection

- **Team:** Andrew Moyle, Kamila Kulmambetova, Håkon Nese, Erik Berthelsen [5, 83].
- **Summary:** Processed ~1,200 Sentinel-1/2 satellite radar images per location across 446 North Sea areas from 2015 to 2026 [83, 85]. Successfully re-discovered the known *Motor* natural oil seep as candidate #1 without prior tuning [86, 87, 89].
