# Estado limpo: apaga os dados do líder (mantém replicas.txt) e os das réplicas (mantém chave.*).
# Correr na pasta tpf-sd, com líder e réplicas PARADOS.   Uso: .\limpar.ps1
$ErrorActionPreference = 'Stop'
if (-not (Test-Path tpf-lider\dados\replicas.txt)) { Write-Host "Falta tpf-lider\dados\replicas.txt - parei."; exit 1 }
Copy-Item tpf-lider\dados\replicas.txt .\replicas.txt.bak -Force
Remove-Item tpf-lider\dados -Recurse -Force
New-Item -ItemType Directory tpf-lider\dados | Out-Null
Copy-Item .\replicas.txt.bak tpf-lider\dados\replicas.txt
foreach ($r in 'A','B','C','D','E') { if (Test-Path replicas\dados-$r) { Get-ChildItem replicas\dados-$r -Exclude chave.* | Remove-Item -Recurse -Force } }
Remove-Item replicas\eventos-*.txt -Force -ErrorAction SilentlyContinue
Remove-Item tpf-lider\*.antes.txt -Force -ErrorAction SilentlyContinue
Remove-Item falhas.txt -Force -ErrorAction SilentlyContinue
Write-Host "Estado limpo. Podes arrancar o líder e as réplicas."
