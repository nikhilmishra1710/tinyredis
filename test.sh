#!/bin/bash

# Exit on error
set -e

# Compile both clients
g++ client.cpp -o client

# Run two clients in the background
./client 1 
