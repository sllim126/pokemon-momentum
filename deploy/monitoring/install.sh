#!/usr/bin/env bash
# Install or update the Grafana monitoring for Pokemon Momentum on this host.
# Safe to run again after changing anything in deploy/monitoring/. Needs sudo.
# Full description: "Monitoring" in docs/operator_runbook.txt.
#
# What it does:
#   1. node-exporter's text-file folder: group adam, group-writable, so the cron jobs
#      (run as adam) can write their status files there.
#   2. blackbox exporter (apt package prometheus-blackbox-exporter): listen on localhost only.
#   3. Prometheus: copy prometheus_momentum.yml to /etc/prometheus/momentum_scrape.yml (and
#      nodes.yml to momentum_nodes.yml) and make prometheus.yml load it (a dated backup of
#      prometheus.yml is kept first). If an installed copy differs from this folder's, it stops
#      and shows the difference instead: part of the scrape setup is moving to the owner's
#      private monitoring, and a silent copy could put back an older version. Rerun with
#      --prometheus to copy anyway.
#   4. Grafana: the five Pokemon dashboards (install_dashboards.sh), once the one-time
#      switch_dashboard_provider.sh has moved Grafana to the copied folder.
#
# What it no longer does (2026-12-23, home-lab monitoring hand-over): install the Grafana data
# sources (grafana/provisioning/datasources.yml) or start the exporter containers in
# docker-compose.yml (cAdvisor, pve-exporter, UnPoller, snmp-exporter). Both are shared with the
# owner's other projects and are being handed to the private monitoring setup; the installed
# data sources and the running containers stay as they are. The files stay here until that
# hand-over is done.
# The crontab lines (collector every minute, run_job.py around each cron job) are separate:
# see deploy/crontab.txt.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
TEXTFILE_DIR=/var/lib/prometheus/node-exporter
PROM_MAIN=/etc/prometheus/prometheus.yml
PROM_EXTRA=/etc/prometheus/momentum_scrape.yml
PROM_NODES=/etc/prometheus/momentum_nodes.yml
DASH_DIR=/var/lib/grafana/dashboards/pokemon-momentum
FORCE_PROM=0
[ "${1:-}" = "--prometheus" ] && FORCE_PROM=1

echo "== text-file folder"
sudo chgrp adam "$TEXTFILE_DIR"
sudo chmod 2775 "$TEXTFILE_DIR"

echo "== blackbox exporter (localhost only)"
if ! grep -q 'web.listen-address' /etc/default/prometheus-blackbox-exporter; then
  sudo sed -i 's|^ARGS="\(.*\)"|ARGS="\1 --web.listen-address=127.0.0.1:9115"|' /etc/default/prometheus-blackbox-exporter
  sudo systemctl restart prometheus-blackbox-exporter
fi

echo "== Prometheus"
changed=0
for pair in "prometheus_momentum.yml:$PROM_EXTRA" "nodes.yml:$PROM_NODES"; do
  src="$HERE/${pair%%:*}" dest="${pair#*:}"
  if [ -e "$dest" ] && ! cmp -s "$src" "$dest"; then
    if [ $FORCE_PROM = 0 ]; then
      echo "$dest differs from ${src#"$HERE"/} (diff below). Not copied; rerun with --prometheus to copy." >&2
      diff -u "$dest" "$src" >&2 || true
      continue
    fi
  fi
  if ! cmp -s "$src" "$dest" 2>/dev/null; then
    sudo install -m 644 "$src" "$dest"
    changed=1
  fi
done
if ! grep -q "^scrape_config_files:" "$PROM_MAIN"; then
  sudo cp -p "$PROM_MAIN" "$PROM_MAIN.bak-$(date +%Y%m%d%H%M%S)"
  printf '\n# Pokemon Momentum scrape jobs (deploy/monitoring/install.sh)\nscrape_config_files:\n  - %s\n' "$PROM_EXTRA" \
    | sudo tee -a "$PROM_MAIN" >/dev/null
  changed=1
fi
promtool check config "$PROM_MAIN"
if [ $changed = 1 ]; then
  sudo systemctl reload prometheus || sudo systemctl restart prometheus
fi

echo "== Grafana dashboards"
# The switch is done once the Home lab entry has its own file (switch_dashboard_provider.sh step
# 3). Until then the installed pokemon-momentum.yml also holds the Home lab provider, so it must
# not be replaced.
if sudo test -e /etc/grafana/provisioning/dashboards/homelab.yml && [ -d "$DASH_DIR" ]; then
  "$HERE/install_dashboards.sh"
  # Keep the Pokemon-only provider in place (a provider change needs a restart).
  if ! sudo cmp -s "$HERE/grafana/provisioning/dashboards.yml" /etc/grafana/provisioning/dashboards/pokemon-momentum.yml; then
    sudo install -m 644 -g grafana "$HERE/grafana/provisioning/dashboards.yml" \
      /etc/grafana/provisioning/dashboards/pokemon-momentum.yml
    sudo systemctl restart grafana-server
  fi
else
  echo "Not switched yet: run deploy/monitoring/switch_dashboard_provider.sh apply once." >&2
fi
# Grafana's home page: since 2026-11-05 it is the owner's cross-project "Everything" dashboard,
# set by a private repository. Only when no home page is set at all, use Overview.
if ! sudo grep -q '^GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=' /etc/default/grafana-server; then
  echo "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=$DASH_DIR/overview.json" | sudo tee -a /etc/default/grafana-server >/dev/null
  sudo systemctl restart grafana-server
fi

echo "Done. Grafana: http://192.168.1.240:3000 (folder 'Pokemon Momentum')."
