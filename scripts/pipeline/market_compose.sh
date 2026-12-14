# Sourced (not run) by the run_*_host.sh job scripts and deploy/update_market.sh.
#
# Defines `market_compose`, a docker-compose call for the market site that always uses the
# live clone's compose file (MARKET_CODE_DIR, normally ~/poke6s-market) with this repo folder
# as the project directory. Why: the repo folder /opt/pokemon-momentum is where coding
# sessions work and switch branches. A job that ran plain `docker-compose up` there while an
# older branch was checked out would recreate the live container from that branch's compose
# file, putting the folder's code back on the live site. Data, logs, .env and the compose
# project name ("pokemon-momentum") stay those of the repo folder either way.
#
# MARKET_CODE_DIR comes from the environment, else from its one line in .env (only that line
# is read). With neither, or with no compose file there, it falls back to plain
# `docker-compose` in the repo folder, which is how things ran before the clone existed.

MARKET_REPO_DIR="${MARKET_REPO_DIR:-/opt/pokemon-momentum}"
if [ -z "${MARKET_CODE_DIR:-}" ] && [ -r "$MARKET_REPO_DIR/.env" ]; then
  MARKET_CODE_DIR="$(grep -m1 '^MARKET_CODE_DIR=' "$MARKET_REPO_DIR/.env" | cut -d= -f2- | tr -d '"'"'"'')"
fi
if [ -n "${MARKET_CODE_DIR:-}" ] && [ -f "$MARKET_CODE_DIR/docker-compose.yml" ]; then
  export MARKET_CODE_DIR
  market_compose() {
    docker-compose --project-directory "$MARKET_REPO_DIR" -f "$MARKET_CODE_DIR/docker-compose.yml" "$@"
  }
else
  unset MARKET_CODE_DIR
  market_compose() {
    (cd "$MARKET_REPO_DIR" && docker-compose "$@")
  }
fi
