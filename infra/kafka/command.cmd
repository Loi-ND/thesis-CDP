Invoke-RestMethod `
    -Uri "http://localhost:8083/connectors" `
    -Method POST `
    -ContentType "application/json" `
    -InFile ".\minio-s3-sink.json"