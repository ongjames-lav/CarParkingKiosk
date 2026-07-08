# SPAZE Car Parking Kiosk

A Flask-based server and frontend interface for the SPAZE Car Parking Kiosk. This application handles ticket printing, gate entry/exit actions, slot configurations, and real-time event streaming for parking systems.

## Features

- **Flask Backend & UI Interface**: Integrated server serving a modern, high-performance HTML/CSS/JS frontend kiosk interface.
- **Real-time Event Streaming**: Uses Server-Sent Events (SSE) to receive and broadcast parking events instantaneously.
- **Hardware Integration**: Features integration with parking gates, ticket printers, and status monitors.
- **Gevent Integration**: Utilizes Gevent for cooperative multitasking and high-concurrency connection handling.
- **Robust Cache**: Periodically caches active ticket configs and parking slot statuses to remain operational even during database connectivity drops.

## Project Structure

- `kiosk_server.py`: Core server script running the Flask application.
- `gunicorn_config.py`: Configuration file for deploying with Gunicorn.
- `kiosk-start.sh` / `start_kiosk.sh`: Shell scripts to easily spin up the server on kiosk start.

## Setup and Installation

1. **Clone the repository**:
   ```bash
   git clone https://github.com/ongjames-lav/CarParkingKiosk.git
   cd CarParkingKiosk
   ```

2. **Install dependencies**:
   ```bash
   pip install Flask requests gevent gunicorn
   ```

3. **Run the server locally**:
   ```bash
   python kiosk_server.py
   ```

4. **Run in Production (using Gunicorn)**:
   ```bash
   gunicorn -c gunicorn_config.py kiosk_server:app
   ```
