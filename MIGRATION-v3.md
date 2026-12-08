# Migração para a ponte v3 — deploy no PC + rollback

> Só executar **depois** da integração (`V3-INTEGRATION.md`) e com
> os testes verdes. Nada aqui toca na ponte viva antes da hora.

## 0. Pré-requisitos

- [ ] Go-ahead do João para o transplante (ver README-v3.md).
      **Dado em 2026-12-08 01:52 EST, com as 9 decisões (DECISIONS.md).**
      O transplante em si ficou BLOQUEADO neste turno por uma checagem
      de risco de execução sobre o conteúdo do repo — ver README-v3.md,
      "O que falta". Não pular este item: sem o `server.py` integrado,
      não há o que deployar.
- [ ] Branch `muse/ponte-v3` com os 3 módulos + `server.py` integrado
      + testes da v2 e da v3 verdes.
- [ ] Nenhum turno em voo na ponte viva (conferir `/status`:
      `turn_in_flight` tem que ser `false`). Se houver, esperar
      fechar — o deploy mata o processo do Claude e o turno morre
      junto (a sessão retoma com `--resume`, mas o brief em voo não).
- [ ] Login do Claude Code válido (conferir `/status` → `login`).
      **Atenção:** em 2026-12-08 o login expirava em 09/12/2026 —
      renovar com `claude login` antes, se já tiver vencido.

## 1. Conferir o que realmente roda no PC (antes de copiar nada)

No PowerShell do PC, na pasta da ponte (onde está o `server.py` vivo):

```powershell
cd C:\caminho\da\ponte
Get-FileHash .\server.py -Algorithm SHA256
git -C C:\caminho\do\repo-muse-bridge rev-parse HEAD
```

- Se o hash do vivo for igual ao do HEAD do GitHub (`3406dbb2…`
  para o HEAD `7368110fa`), o vivo é o GitHub — pode transplantar
  a partir do GitHub.
- Se divergir, o vivo tem mudanças não commitadas: **o deploy parte
  do arquivo vivo**, não do GitHub. Copie o vivo para a branch
  `muse/ponte-v3` primeiro e integre sobre ele.
- Faça backup antes de qualquer coisa:

```powershell
$dest = "$env:USERPROFILE\.muse-bridge\backup-v2-$(Get-Date -Format 'yyyyMMdd-HHmmss')"
New-Item -ItemType Directory -Force -Path $dest | Out-Null
Copy-Item .\server.py, .\Install.ps1 -Destination $dest
Write-Host "Backup em $dest"
```

## 2. Deploy

Na pasta do repo `muse-bridge` no PC:

```powershell
git pull origin main
git checkout muse/ponte-v3
```

Copie os arquivos da branch para a pasta da ponte (onde a tarefa
aponta), se não for a mesma pasta. Depois, **Stop + Start** da tarefa
(nunca `Restart-ScheduledTask`, que não existe neste PowerShell):

```powershell
Stop-ScheduledTask -TaskName MuseBridge
Start-Sleep -Seconds 3
Get-CimInstance Win32_Process -Filter "Name = 'python.exe'" |
  Where-Object { $_.CommandLine -like "*muse-bridge\server.py*" } |
  Select-Object ProcessId, CommandLine
Start-ScheduledTask -TaskName MuseBridge
Start-Sleep -Seconds 5
```

A listagem do meio tem que estar **vazia**: se ainda houver um
`python.exe` com `server.py` na linha de comando, o processo antigo
não morreu — mate com `Stop-Process -Id <pid> -Force` e repita o
Start. (A tarefa tem `RestartCount 3`, então ela pode ressuscitar o
processo antigo se você só matar o python sem parar a tarefa.)

## 3. Verificação pós-deploy

```powershell
$ip = (tailscale ip -4).Trim()
Invoke-WebRequest -Uri "http://${ip}:8000/health" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/sessions" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/transcript" -UseBasicParsing
```

Esperado:

- `/health` → `{"ok": true, ...}` com as sessões listadas.
- `/sessions` → só a `default`, viva, no repo do `state.json`.
- `/transcript` → página com o seletor de sessão no topo.
- `~\..muse-bridge\sessao.log` sem traceback; últimas linhas
  mostrando a sessão `default` restaurada (repo/modelo/resume).

Smoke test de multi-sessão (com um repo pequeno, sem turno do Nootrie
em voo):

```powershell
Invoke-WebRequest -Uri "http://${ip}:8000/sessions" -Method Post `
  -Body '{"name":"mmorpg","repo":"C:\projects\nootrie-wt-agents"}' `
  -ContentType "application/json" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/sessions/mmorpg/status" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/sessions/default/status" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/pc/health" -UseBasicParsing
Invoke-WebRequest -Uri "http://${ip}:8000/pc/screenshot?monitor=all" -UseBasicParsing
```

Esperado: as duas sessões vivas ao mesmo tempo; `/pc/health`
respondendo; screenshot devolvendo PNG. Depois apague a sessão de
teste: `Invoke-WebRequest -Uri "http://${ip}:8000/sessions/mmorpg"
-Method Delete -UseBasicParsing`.

## 4. Rollback para a v2

Se qualquer verificação falhar:

```powershell
Stop-ScheduledTask -TaskName MuseBridge
Start-Sleep -Seconds 3
Copy-Item "$dest\server.py" -Destination .\server.py -Force
Copy-Item "$dest\Install.ps1" -Destination .\Install.ps1 -Force
Start-ScheduledTask -TaskName MuseBridge
Start-Sleep -Seconds 5
$ip = (tailscale ip -4).Trim()
Invoke-WebRequest -Uri "http://${ip}:8000/health" -UseBasicParsing
```

(`$dest` é a pasta de backup do passo 1.) O `state.json` e os JSONL
da v2 não são tocados pela v3 — a v2 volta e retoma a sessão com
`--resume` normalmente. As pastas `sessions/<nome>/` que a v3 criou
ficam órfãs no disco e podem ser apagadas depois, com calma.

Se a v3 já tiver criado sessões além da `default` e o rollback voltar
para a v2, essas sessões morrem junto (a v2 só conhece uma sessão).
Avise a Muse antes de rodar turnos nessas sessões.
