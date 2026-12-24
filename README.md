# Climate Data Dashboard

A dynamic web dashboard for visualizing daily climate data across Atlantic Canada provinces (NB, NL, NS, PEI).

[Open the live viewer](https://robertgwx.github.io/atl-climate-viewer/)

## Features

- Interactive charts for temperature and precipitation
- Province and location selection
- Responsive design (Bootstrap 5)
- Data sourced from CSV files in `climate_data/`

## Project Structure

```
scripts/fetch_and_update_data.py        # Script to fetch and update climate data
scripts/generate_locations_json.py      # Script to generate locations.json from CSVs
index.html                      # Main dashboard web page
locations.json                  # Location metadata for the dashboard
climate_data/                   # Climate data CSVs organized by province
    NB/
    NL/
    NS/
    PEI/
```

## Getting Started

1. **Clone the repository:**
   ```sh
   git clone https://github.com/robertgwx/atl-climate-viewer.git
   cd atl-climate-viewer
   ```

2. **Update or fetch data (optional):**
   ```sh
   python3 scripts/fetch_and_update_data.py
   ```

3. **Generate `locations.json`:**
   ```sh
   python3 scripts/generate_locations_json.py
   ```

4. **Start a local server and open http://localhost:8000/**
   ```sh
   python3 -m http.server 8000
   ```

## Dependencies

- Python 3.x (for data scripts)
- [Bootstrap 5](https://getbootstrap.com/)
- [PapaParse](https://www.papaparse.com/) (CSV parsing)
- [Chart.js](https://www.chartjs.org/) (charts)

## Data Sources

Climate data CSVs are organized by province in the `climate_data/` directory.

## License

MIT License

---

*Made with ❤️ for Atlantic Canada climate data exploration.*