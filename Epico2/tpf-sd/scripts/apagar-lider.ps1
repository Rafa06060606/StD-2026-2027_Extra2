# Guarda os eventos do líder, apaga o disco do líder (mantém master.key e replicas.txt) e repõe os eventos.
# Correr na pasta tpf-sd com o LÍDER PARADO.   Uso: .\apagar-lider.ps1
$ErrorActionPreference = 'Stop'
Copy-Item tpf-lider\dados\eventos-lider.txt tpf-lider\eventos-lider.antes.txt -Force
Copy-Item tpf-lider\dados\eventos-sistema.txt tpf-lider\eventos-sistema.antes.txt -Force
Get-ChildItem tpf-lider\dados -Exclude master.key,replicas.txt | Remove-Item -Recurse -Force
Copy-Item tpf-lider\*.antes.txt tpf-lider\dados\
Get-ChildItem tpf-lider\dados | Select-Object Name
Write-Host "Líder apagado. Arranca as réplicas e depois o líder (recuperação total)."
