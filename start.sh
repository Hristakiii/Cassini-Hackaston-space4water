#!/bin/bash
# AquaMK — Startup Script
# Run this from the aquamk/ directory

echo ""
echo "╔════════════════════════════════════════╗"
echo "║         AquaMK — Water Monitor         ║"
echo "║   Copernicus · Galileo · EGNUS         ║"
echo "╚════════════════════════════════════════╝"
echo ""
echo "▶  Starting server on http://localhost:8000"
echo "▶  SSE real-time stream: /api/stream"
echo "▶  Reports API:          /api/reports"
echo "▶  Press Ctrl+C to stop"
echo ""

cd "$(dirname "$0")"
python3 server.py
