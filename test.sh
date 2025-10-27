#!/bin/bash

# Compile both clients
g++ client.cpp -o client

# Run two clients in background
./client 1 
