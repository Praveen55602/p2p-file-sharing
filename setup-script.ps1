$Nodes = @("peer-one", "peer-two", "peer-three", "peer-four", "peer-five")
$BaseDrive = "D:\Projects\p2p-docker-setup"

foreach ($Node in $Nodes){
    $ChunkDir = "$BaseDrive\$Node\chunks"
    $DownloadDir = "$BaseDrive\$Node\downloads"

    # Create Windows folders with correct permissions
    if (!(Test-Path $ChunkDir)) { New-Item -ItemType Directory -Force -Path $ChunkDir }
    if (!(Test-Path $DownloadDir)) { New-Item -ItemType Directory -Force -Path $DownloadDir }
    
    Write-Host "Prepared folders for $Node" -ForegroundColor Cyan
}

# Now that folders exist, launch everything via Compose
Write-Host "Launching P2P Network..." -ForegroundColor Green
# docker-compose up -d