# Mata a réplica indicada E regista o instante em falhas.txt (acrescenta uma linha).
# Uso: .\matar.ps1 A        (na pasta tpf-sd)
param([Parameter(Mandatory=$true)][string]$Replica)
$t = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
"$Replica;$t" | Out-File -Encoding ascii -Append falhas.txt
Get-CimInstance Win32_Process -Filter "name='java.exe'" | Where-Object { $_.CommandLine -match "ReplicaService $Replica " } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Write-Host "Réplica $Replica morta @ $t (guardado em falhas.txt)"
