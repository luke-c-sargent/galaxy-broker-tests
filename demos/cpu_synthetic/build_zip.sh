#!/bin/sh
# Build app.zip next to this script: the app directory without caches.
cd "$(dirname "$0")/app" && rm -f ../app.zip && zip -qr ../app.zip . -x '*/__pycache__/*' '*.pyc'
