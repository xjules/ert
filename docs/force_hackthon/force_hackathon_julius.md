---
marp: true
theme: default
paginate: true
# header: "FORCE VibeCode Hackathon 2026"
#footer: "Source Grounded Presentation"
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
### The 4th edition

---

## Hackathon Overview

- **Theme:** Vibecoding geoscience — exploring how domain experts and AI coding agents collaborate
- **Dates:** 18–20 November 2026
- **Venue:** Havtil Conference Centre in Stavanger, Norway
- **Participants:** more than 48 participants
    - We formed 17 teams / projects

---

## Hackathon Overview - cont.

- **Team:** Coordinated by Peter Bormann (ConocoPhillips Norway), Ciprian-Teodor Panaitescu (Equinor), Lukas Mosser (AkerBP), Bjørn Atle Vorland & Majid Hajian (Microsoft Azure/Foundry), Linn Smerud (SODIR / Sokkeldirektoratet), and Matt Hall (Equinor)
  - Official custom beers brewed by P. Bormann served at pre-event

- **Tokens:** 100 USD worth of tokens per participant
- **Data:** public datasets and Sodir open data, plus 2.1 GB of KSAT SAR data
- **Final presentations:** 4-minute presentations with no Q&A

---
<!---
## Datasets

- **[Sodir](https://www.sodir.no/) open data:** fields, wellbores, production and survey data from the NCS
- **Text corpus:** public oil & gas documents from Norway, UK and the Netherlands ([Zenodo](https://zenodo.org/records/10775273))
- **Wellbore completion reports:** 4,462 NCS reports, PDF + JSON ([Zenodo](https://doi.org/10.5281/zenodo.24320092))
- **RealPore:** porosity, permeability and rock type from 1,240 Norwegian wells ([Zenodo](https://zenodo.org/records/4723018))
- **FORCE 2020:** well logs and lithofacies from the ML competition ([Zenodo](https://zenodo.org/records/4351156))
- **Adele 3D seismic:** SEG-Y survey from the FORCE 2020 competition ([Zenodo](https://zenodo.org/records/4299758))
- **KSAT:** 2.1 GB of SAR imagery for North Sea oil seep detection

---
-->
## AI / IDE tool - Jack (https://getjack.dev/)

- **What:** Jack Runtime, a free MCP server + local daemon that lets one coding agent orchestrate the others
- **How:** `jack run <harness>` (eg. GitHub Copilot) gives you tools like `spawn`, `send`, `events` and a shared task board
- **Why:** lowers the technical barrier for domain experts without coding skills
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

- AVO workflow utilizing rock physics, seismic ties, and 20,000-realization Monte Carlo simulations and quantified lithology, porosity, and gas probabilities across 3D seismic volumes
![alt text](image_proj_8.png)

---
