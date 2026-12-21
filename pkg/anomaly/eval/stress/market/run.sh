#!/usr/bin/env bash
# Run from the repo root. Pass just calibrated_ar to refresh a Bruin row.
set -euo pipefail
here=pkg/anomaly/eval/stress/market
export MARKET=${MARKET:-"$PWD/.amp/in/orb-backup/market"}
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
mkdir -p "$MARKET"
py=$MARKET/env/bin/python
methods=(calibrated_ar elementary deequ gaussian persist adtk_iqr autoets twitter prophet soda merlion)
if (( $# )); then methods=("$@"); fi

score() {
    METHODS="$1" go test -tags no_duckdb_arrow -count=1 -timeout=30m -v \
        -overlay="$here/overlay.json" -run '^TestMarket$' ./pkg/anomaly/eval
}

if [[ ${#methods[@]} == 1 && ${methods[0]} == calibrated_ar ]]; then
    score calibrated_ar
    exit
fi

score ''
if [[ ! -x $py ]]; then uv venv --python 3.11.16 "$MARKET/env"; fi
uv pip sync --python "$py" "$here/requirements.txt"
export PATH="$("$py" -c 'import jdk4py; print(jdk4py.JAVA_HOME)')/bin:$PATH"
export JAVA_TOOL_OPTIONS='-Xmx700m -XX:ActiveProcessorCount=1'

for method in "${methods[@]}"; do
    case $method in
        elementary)
            export ELEMENTARY=$MARKET/elementary
            rev=691fbec340f7b6ecbe9c165737c535630789d094
            for macro in data_monitoring/anomaly_detection/get_anomaly_scores_query data_monitoring/monitors/column_numeric_monitors tests/test_utils/get_anomaly_query; do
                path="macros/edr/$macro.sql"
                curl --retry 3 -fsSL "https://raw.githubusercontent.com/elementary-data/dbt-data-reliability/$rev/$path" --create-dirs -o "$ELEMENTARY/$path"
            done
            "$py" "$here/elementary_sql.py" ;;
        deequ)
            d=$MARKET/scala
            mkdir -p "$d"
            base=https://repo.maven.apache.org/maven2
            curl --retry 3 -fsSL "$base/com/amazon/deequ/deequ/2.1.0-spark-3.5/deequ-2.1.0-spark-3.5.jar" -o "$d/deequ.jar"
            for n in library compiler reflect; do
                curl --retry 3 -fsSL "$base/org/scala-lang/scala-$n/2.12.20/scala-$n-2.12.20.jar" -o "$d/$n.jar"
            done
            jq -r '.[]|select(.Group!="extra")|[.Group,.N,.Start]|join(",")' "$MARKET/index.json" > "$MARKET/deequ.csv"
            java -cp "$d/*" scala.tools.nsc.Main -usejavacp -d "$d" "$here/Deequ.scala"
            java -cp "$d:$d/*" Deequ ;;
        twitter)
            export TWITTER=$MARKET/twitter
            rev=1f5deaa1609f8f1964c1e905c7a8ad2d1d0dc718
            curl --retry 3 -fsSL "https://raw.githubusercontent.com/twitter/AnomalyDetection/$rev/R/detect_anoms.R" --create-dirs -o "$TWITTER/R/detect_anoms.R"
            cp "$here/twitter/rolling.cpp" "$MARKET/"
            R CMD SHLIB "$MARKET/rolling.cpp"
            jq -r '(["Group","N","period"], (.[]|select(.Group!="extra")|[.Group,.N,
                (if .Seconds==86400 then 7 elif .Seconds==604800 then 4
                 elif .Seconds==3600 or .Family=="YAHOO" then 24 elif .Seconds==600 then 6
                 elif .Seconds==1800 then 48 else 12 end)]))|@csv' "$MARKET/index.json" > "$MARKET/twitter.csv"
            Rscript "$here/twitter/replay.R" ;;
        merlion) "$py" "$here/merlion_run.py" ;;
        persist|adtk_iqr|autoets|prophet|soda) "$py" "$here/detectors.py" "$method" ;;
    esac
done
score "$(IFS=,; echo "${methods[*]}")"
"$py" "$here/report.py" "${methods[@]}"
