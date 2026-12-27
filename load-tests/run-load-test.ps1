
param(
  [string]$BaseUrl = "http://localhost:3000",
  [int]$TargetRps = 3000,
  [int]$InitialStock = 100,
  [string]$Duration = "20s"
)

New-Item -ItemType Directory -Force -Path "load-tests/results" | Out-Null

if (Get-Command k6 -ErrorAction SilentlyContinue) {
  k6 run -e BASE_URL=$BaseUrl -e TARGET_RPS=$TargetRps -e INITIAL_STOCK=$InitialStock -e DURATION=$Duration load-tests/flash-sale.js
}
else {
  Write-Host "Local k6 not found. Running k6 using Docker..."

  docker run --rm --network host -v "${PWD}:/work" -w /work grafana/k6 run `
    -e BASE_URL=$BaseUrl `
    -e TARGET_RPS=$TargetRps `
    -e INITIAL_STOCK=$InitialStock `
    -e DURATION=$Duration `
    load-tests/flash-sale.js
}
