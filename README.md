# Network Monitor

A lightweight, self-hosted network monitor for Raspberry Pi and Linux. No third-party Python packages required.

## Latest version — v5.1.2

- Color-coded HTML outage, recovery and reminder emails with plain-text fallback.
- Alert timestamps use the Pi's local time zone, including daylight saving time.
- Recovery notifications include the outage start time and human-readable downtime.
- Existing database and CSV timestamps remain UTC.

## Features

- Live web dashboard, ping latency graphs and 24-hour, 7-day and 30-day uptime.
- Device outage and recovery notifications, browser notifications where supported, Gmail alerts and persistent email queue.
- Internet and DNS health indicators, daily email summaries and configurable history retention.
- CSV export of ping history, uptime, outages and network health; device names included where applicable.
- Browser-based configuration and automatic startup with systemd.

## Screenshots

### Main Dashboard
Live device monitoring, network health,
uptime statistics and response time graphs.

![Network Monitor Dashboard](screenshots/dashboard.png)

### Internet Outage Detection
Color-coded indicators provide immediate
visibility of network problems.

![Network Outage Detection](screenshots/network-outage.png)

### Device Configuration
Manage monitored devices directly from your browser.

![Device Configuration](screenshots/configuration.png)

### Alert Configuration
Configure Gmail notifications, daily summaries
and database retention.

![Alert Configuration](screenshots/alerts.png)

### CSV Export
Export historical monitoring data for further analysis.

![CSV Export](screenshots/csv-export.png)

## Installation

Requires Python 3.7+, systemd, ping (iputils-ping on Raspberry Pi OS), and sudo for service installation. Python 3.7 is supported for legacy installations but is end-of-life; use a maintained Python version for new systems.

```bash
sudo apt install python3 iputils-ping git
git clone https://github.com/MorgulWWIV/network-monitor.git
cd network-monitor
bash install.sh
```

Open `http://<pi-ip>:8080`. Go to Configuration to replace the example devices with your own. In Gmail and alert settings, set your actual gateway address. The installer preserves existing local configuration and data files. For an existing installation, back up your database and configuration before upgrading; do not run two instances against the same port or database.

For manual operation without systemd, copy `devices.example.json` to `devices.json` and run `python3 network_monitor.py`.

## Gmail alerts

Enable Google two-step verification and create an app password if your account supports it. From the installation directory, enter the app password without putting it into shell history:

```bash
umask 077
read -rs -p 'Gmail app password: ' password; echo
printf '%s\n' "$password" > .gmail-app-password
unset password
chmod 600 .gmail-app-password
```

Open `/alerts`, enter the sender Gmail address and recipient, enable email alerts, save, and send a test email. Daily summaries are optional and use the Pi local time for scheduling. The Send Summary Now button queues a manual report. Outage and recovery emails display local timestamps; daily report periods remain UTC. Messages are queued when connectivity is unavailable and retried when internet and DNS are available. Gmail account policies may prevent app-password use.

## History and exports

SQLite stores history locally. Default retention is 90 days for ping and network health history and 365 days for outage events. Latest device checks and last successful checks may be retained beyond the cutoff. Cleanup reuses database space rather than guaranteeing a smaller file. Back up before enabling or shortening retention. CSV dates and timestamps are UTC. Uptime is based on recorded checks, not continuous measurement; downtime is estimated. Internet health uses ICMP reachability to public targets and DNS resolution, not a full application-level connectivity test. Device names in historical exports reflect current configuration or last known event names.

## Service management

```bash
sudo systemctl status network-monitor
sudo systemctl restart network-monitor
sudo journalctl -u network-monitor -n 50 --no-pager
bash uninstall.sh
```

Uninstall removes the service only, preserving files and history.

## Security and privacy

The dashboard and configuration API have no authentication or HTTPS. Use only on a trusted LAN; never expose port 8080 to the internet. Restrict access with firewall rules or an authenticated reverse proxy. Browser notifications may require a secure context. Do not commit real devices.json, alerts.json, .gmail-app-password, databases, backups or screenshots containing private addresses or email details. The examples contain generic placeholder devices only.

## License

MIT. See LICENSE.
