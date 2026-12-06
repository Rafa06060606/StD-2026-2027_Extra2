# Corre o ArquivoCheck com as réplicas que existirem. Uso: .\auditar.ps1   (na pasta tpf-sd)
chcp 65001 | Out-Null
$reps = Get-ChildItem replicas -Directory -Filter 'dados-*' | ForEach-Object { "replicas\$($_.Name)" }
$args2 = @('-cp','tpf-lider\target\classes','tpf.ArquivoCheck','tpf-lider\dados') + $reps
if (Test-Path falhas.txt) { $args2 += 'falhas.txt' }
java @args2
