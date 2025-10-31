#!/bin/bash

# Exit on error
set -e

# Compile both clients
g++ client.cpp -o client
g++ client2.cpp -o client2

# Run two clients in the background
./client 1 &
./client 2 &

# Wait 2 seconds before starting client2
sleep 2

# Run client2 in foreground
./client2
