#!/bin/bash

# Azure Real-time Streaming Analytics Deployment Script
set -e

REPO_NAME="azure-realtime-streaming"
REPO_DESCRIPTION="Real-time data streaming and analytics platform built on Azure Event Hubs and Stream Analytics"

echo "🌊 Deploying $REPO_NAME to GitHub..."

# Initialize git repository
git init
git add .
git commit -m "Initial commit: Azure Real-time Streaming Analytics

- High-throughput event processing with Azure Event Hubs
- Real-time analytics with Stream Analytics
- Complex event processing and pattern detection
- Live Power BI dashboards
- Anomaly detection algorithms
- Enterprise-grade monitoring and alerting"

# Create GitHub repository
gh repo create $REPO_NAME --public --description "$REPO_DESCRIPTION" --confirm

# Set remote and push
git branch -M main
git remote add origin https://github.com/Lokesh5055d/$REPO_NAME.git
git push -u origin main

echo "✅ Successfully deployed $REPO_NAME to GitHub"
echo "🔗 Repository URL: https://github.com/Lokesh5055d/$REPO_NAME"