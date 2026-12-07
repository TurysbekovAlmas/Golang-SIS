# SIS Project - Checkpoint 3: Concurrent Text Analyzer with HTTP API

## Overview
This application is the final stage of the SIS project. It exposes the in-memory concurrent **Text Analyzer** (built with a bounded queue and worker pool) over an HTTP API using Go's standard `net/http` package, complete with `context` cancellation/timeouts and graceful shutdown.

## Building and Running

```bash
go build -o text-analyzer .
./text-analyzer