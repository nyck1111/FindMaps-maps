"""Builds vehicles.json, the year / make / model list FindMap's Add Vehicle
screen uses offline, from the U.S. government's free vehicle database
(NHTSA vPIC: public domain, no key needed).

usage: build_vehicle_list.py OUT.json [--previous OLD.json] [--full]

For each make and model year since 1981, the passenger cars, trucks and
SUVs/minivans ("multipurpose passenger vehicles") it sold, each with a
body style the app draws (sedan, suv, pickup, minivan, van, coupe,
hatchback; the owner can change it). Monthly runs only redo the last 3
model years and keep the rest from the previous file; --full redoes all.

vehicles.json:
  {"updated": "...", "source": "...",
   "makes": {"Honda": {"2015": [["Accord", "sedan"], ["CR-V", "suv"], ...]}}}
"""
import datetime
import json
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

API = "https://vpic.nhtsa.dot.gov/api/vehicles/GetModelsForMakeYear/make/{make}/modelyear/{year}/vehicletype/{kind}?format=json"
FIRST_YEAR = 1981

# The makes on the list, as FindMap shows them (vPIC writes them in capitals).
MAKES = [
    "Acura", "Alfa Romeo", "Aston Martin", "Audi", "Bentley", "BMW", "Buick", "Cadillac",
    "Chevrolet", "Chrysler", "Daewoo", "Dodge", "Eagle", "Ferrari", "Fiat", "Fisker", "Ford",
    "Genesis", "Geo", "GMC", "Honda", "Hummer", "Hyundai", "Infiniti", "Isuzu", "Jaguar",
    "Jeep", "Kia", "Lamborghini", "Land Rover", "Lexus", "Lincoln", "Lotus", "Lucid",
    "Maserati", "Maybach", "Mazda", "McLaren", "Mercedes-Benz", "Mercury", "Mini",
    "Mitsubishi", "Nissan", "Oldsmobile", "Plymouth", "Polestar", "Pontiac", "Porsche",
    "Ram", "Rivian", "Rolls-Royce", "Saab", "Saturn", "Scion", "Smart", "Subaru", "Suzuki",
    "Tesla", "Toyota", "VinFast", "Volkswagen", "Volvo",
]

KINDS = [("car", "sedan"), ("mpv", "suv"), ("truck", "pickup")]

# Body styles worth guessing from the name (the owner can change it).
MINIVANS = {"odyssey", "sienna", "pacifica", "grand caravan", "caravan", "carnival", "sedona",
            "quest", "town & country", "town and country", "voyager", "routan", "mpv",
            "montana", "uplander", "relay", "terraza", "entourage", "freestar", "windstar",
            "previa", "mazda5", "5", "silhouette", "trans sport", "venture", "lumina apv",
            "astro", "safari", "aerostar", "villager", "nv200 taxi"}
VANS = {"transit", "transit connect", "e-series", "e-150", "e-250", "e-350", "econoline",
        "express", "savana", "sprinter", "promaster", "promaster city", "nv200", "nv1500",
        "nv2500", "nv3500", "nv", "metris", "city express", "g-series", "chevy van",
        "ram van", "b-series", "esprinter", "e-transit"}
COUPES = {"mustang", "camaro", "challenger", "corvette", "brz", "86", "gr86", "fr-s", "supra",
          "gr supra", "370z", "350z", "300zx", "z", "mx-5 miata", "miata", "mx-5", "rx-7",
          "rx-8", "tc", "genesis coupe", "veloster", "s2000", "prelude", "crx", "del sol",
          "eclipse", "solstice", "sky", "fiero", "firebird", "trans am", "gto", "monte carlo",
          "thunderbird", "cougar", "probe", "911", "boxster", "cayman", "tt", "z4", "slk",
          "sl", "rc", "lc", "q60", "g37 coupe", "nsx", "viper", "srt viper", "tc coupe"}
HATCHBACKS = {"fit", "golf", "gti", "golf r", "e-golf", "mirage", "spark", "versa note",
              "prius", "prius c", "bolt ev", "bolt", "leaf", "cooper", "hardtop", "clubman",
              "fiesta", "yaris", "yaris ia", "rio 5-door", "soul", "accent hatchback",
              "insight", "cr-z", "xd", "xa", "im", "matrix", "vibe", "aveo", "sonic",
              "cruze hatchback", "focus", "c-max", "i3", "500", "500e", "fortwo", "ioniq",
              "elantra gt", "impreza wagon", "crosstrek", "niro", "kona", "bolt euv"}


def body_for(model, kind_body):
    name = model.lower().strip()
    if name in VANS:
        return "van"
    if name in MINIVANS:
        return "minivan"
    if kind_body == "sedan":
        if name in COUPES:
            return "coupe"
        if name in HATCHBACKS:
            return "hatchback"
    return kind_body


_lock = threading.Lock()
_last = [0.0]


def fetch(make, year, kind):
    """One vPIC call, politely spaced (about 4 a second in all), with
    retries when it's busy."""
    url = API.format(make=urllib.parse.quote(make.lower()), year=year, kind=kind)
    for attempt in range(6):
        with _lock:
            wait = _last[0] + 0.25 - time.time()
            if wait > 0:
                time.sleep(wait)
            _last[0] = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "FindMap vehicle list"}),
                                        timeout=60) as response:
                data = json.load(response)
            return [r.get("Model_Name", "").strip() for r in data.get("Results", []) if r.get("Model_Name")]
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ConnectionError) as error:
            delay = 10 * (attempt + 1)
            print(f"  {make} {year} {kind}: {error} (again in {delay} s)", flush=True)
            time.sleep(delay)
    raise RuntimeError(f"vPIC didn't answer for {make} {year} {kind}")


def models_for(make, year):
    """[[model, body], …] for one make and year, sorted, one per name."""
    found = {}
    for kind, body in KINDS:
        for model in fetch(make, year, kind):
            key = model.lower()
            if key not in found:
                found[key] = [model, body_for(model, body)]
    return sorted(found.values(), key=lambda m: m[0].lower())


def main(argv):
    out = argv[0]
    previous = {}
    if "--previous" in argv:
        path = argv[argv.index("--previous") + 1]
        try:
            with open(path) as f:
                previous = json.load(f).get("makes", {})
            print(f"previous list: {sum(len(y) for y in previous.values())} make-years")
        except (OSError, json.JSONDecodeError):
            print("no previous list: building everything")
    full = "--full" in argv or not previous

    newest = datetime.date.today().year + 1
    redo_from = FIRST_YEAR if full else newest - 2
    jobs = [(make, year) for make in MAKES for year in range(redo_from, newest + 1)]
    print(f"{len(jobs)} make-years to ask vPIC for ({'all years' if full else f'{redo_from}–{newest}'})", flush=True)

    makes = {make: dict(previous.get(make, {})) for make in MAKES}
    started = time.time()
    done = 0
    with ThreadPoolExecutor(max_workers=3) as pool:
        for (make, year), models in zip(jobs, pool.map(lambda job: models_for(*job), jobs)):
            done += 1
            if models:
                makes[make][str(year)] = models
            else:
                makes[make].pop(str(year), None)
            if done % 200 == 0:
                print(f"  {done}/{len(jobs)} in {time.time() - started:.0f} s", flush=True)

    makes = {make: dict(sorted(years.items())) for make, years in makes.items() if years}
    manifest = {
        "updated": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "source": "NHTSA vPIC (U.S. government, public domain)",
        "makes": makes,
    }
    with open(out, "w") as f:
        json.dump(manifest, f, separators=(",", ":"))
    total = sum(len(models) for years in makes.values() for models in years.values())
    print(f"{len(makes)} makes, {total} make-year-models, {time.time() - started:.0f} s")


if __name__ == "__main__":
    main(sys.argv[1:])
