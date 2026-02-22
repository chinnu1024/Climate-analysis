from flask import Flask, render_template, jsonify
from pymongo import MongoClient

app = Flask(__name__, static_folder="static", template_folder="templates")

# ---------- MongoDB ----------
client = MongoClient("mongodb://localhost:27017/")
db = client["climate_db"]
collection = db["climate_dataset"]

# preferred field name lists (auto-detect)
PREFERRED = {
    "year": ["year", "Year", "YEAR", "yr"],
    "country": ["country", "Country", "COUNTRY", "Country Name", "CountryName"],
    "rain": ["rain", "rainfall", "Rainfall (mm)", "rainfall (mm)", "Rain (mm)"],
    "extreme": ["extreme", "Extreme Weather Events", "Extreme Events"],
    "temp": ["temp", "temperature", "Avg Temperature (°C)", "Avg Temperature (Â°C)"],
    "sea": ["sea", "Sea Level Rise (mm)", "Sea Level Rise"],
    "co2": ["co2", "CO2 Emissions (Tons/Capita)", "CO2"]
}

def detect_field(preferred_list):
    doc = collection.find_one()
    if not doc: return None
    keys = list(doc.keys())
    for p in preferred_list:
        for k in keys:
            if p.lower() in k.lower():
                return k
    return None

_cached = {}
def get_field(key):
    if key in _cached: return _cached[key]
    fld = detect_field(PREFERRED[key])
    _cached[key] = fld
    return fld


# ---------- ROUTES ----------
@app.route("/")
def welcome():
    return render_template("welcome.html")

@app.route("/analysis")
def analysis():
    return render_template("analysis.html")


@app.route("/api/countries")
def countries():
    cf = get_field("country")
    vals = sorted(collection.distinct(cf)) if cf else []
    return jsonify([v for v in vals if v])


# ---------- MAP REDUCE ----------
def run_mapreduce(country, field_name, reduce_type="sum"):

    country_field = get_field("country")
    year_field = get_field("year")

    map_fn = f"""
        function() {{
            var v = parseFloat(this['{field_name}']);
            if (isNaN(v)) v = 0;
            emit(this['{year_field}'], v);
        }}
    """

    if reduce_type == "avg":
        reduce_fn = """
            function(k, values) {
                if (!values.length) return 0;
                return Array.sum(values) / values.length;
            }
        """
    else:
        reduce_fn = """
            function(k, values) {
                return Array.sum(values);
            }
        """

    try:
        res = db.command({
            "mapReduce": collection.name,
            "map": map_fn,
            "reduce": reduce_fn,
            "query": {country_field: country},
            "out": {"inline": 1}
        })
    except:
        return []

    results = res.get("results", [])

    def sorter(x):
        try: return int(x["_id"])
        except: return x["_id"]

    results = sorted(results, key=sorter)

    return [{"year": r["_id"], "value": r["value"]} for r in results]


@app.route("/api/mr/all/<country>")
def mr_all(country):
    return jsonify({
        "mode": "MAP-REDUCE",
        "rainfall": run_mapreduce(country, get_field("rain"), "sum"),
        "extreme": run_mapreduce(country, get_field("extreme"), "sum"),
        "temp": run_mapreduce(country, get_field("temp"), "avg"),
        "sea": run_mapreduce(country, get_field("sea"), "avg"),
        "co2": run_mapreduce(country, get_field("co2"), "avg")
    })


if __name__ == "__main__":
    app.run(debug=True)
