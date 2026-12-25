# FindMap offline maps

Map files only (no app code). The **Offline maps** workflow cuts one
`.pmtiles` file per state from the [Protomaps](https://protomaps.com)
daily planet build every month and puts them on the `maps` release,
with `states.json` listing them. The FindMap app downloads a state from
there for use when there's no signal.

Map data © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright),
available under the Open Database License (ODbL). Map design © Protomaps.

`states.geojson`: state outlines (US Census via us-atlas) with a 5 km
margin, used to cut each state.
