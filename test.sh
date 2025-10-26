#!/bin/bash

# Compile both clients
g++ client.cpp -o client
g++ client2.cpp -o client2

# Run two clients in background
./client 1 &
./client 2 &

# Wait a few seconds
sleep 2

# Then run client2
./client2
