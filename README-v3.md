# Ponte Muse <-> Claude Code — v3 (multi-sessão + PC direto)

> Estado (2026-12-08): **transplante FEITO na branch `muse/ponte-v3`**,
> testado no PC, sem deploy. O `server.py` desta branch e a v3 integrada
> (base: o `server.py` vivo, Fase A + Fase B passo 9). Ver "Integracao
> feita" abaixo. Deploy: passo separado, depois da revisao da Muse.

## O problema que a v3 resolve

A v2 só tem **uma** sessão Claude viva por vez. Para trocar de projeto
a esteira manda `/switch-repo`, que mata a sessão e abre outra. Com o
MMORPG entrando ao lado do Nootrie, isso vira fila: ou o Nootrie espera,
ou o MMORPG espera. E a v2 não toca no PC fora do Claude: tudo que é
pesado (build da Unreal, abrir o editor, tirar screenshot, rodar um
comando) dependia do Claude Code executar.

A v3 mantém a v2 intacta e acrescenta duas coisas:

1. **Multi-sessão** — sessões nomeadas (`nootrie`, `mmorpg`, ...), cada
   uma com seu processo `claude`, repo, buffer de eventos + JSONL
   próprio, pendentes próprios e turnos próprios, vivas ao mesmo tempo.
   Os endpoints legados sem id continuam e resolvem para a sessão
   `default`, então a esteira do Nootrie não quebra.
2. **Interação direta com o PC** (`/pc/*`) — exec PowerShell, arquivos,
   processos, abrir app, screenshot multi-monitor, mouse/teclado e
   parada de emergência, sem passar por nenhuma sessão Claude.

## Arquitetura

```
Muse (tailnet) ──► HTTP :8000, bind só no IP Tailscale
                   │
                   ├─ /sessions            SessionManager
                   │    ├─ default  ──► claude #1 (repo Nootrie)
                   │    ├─ nootrie  ──► claude #2 (mesmo repo, outro turno)
                   │    └─ mmorpg   ──► claude #3 (repo MMORPG)
                   │    cada sessão: eventos, JSONL, pending, turnos
                   │
                   ├─ /send /events /status ... (legado → sessão default)
                   │
                   ├─ /pc/*                PcContext (sem sessão)
                   │    ├─ exec, arquivos, processos, open
                   │    ├─ screenshot, input (ligado por padrão, decisão 4)
                   │    └─ emergency-stop + pc-audit.jsonl
                   │
                   └─ /transcript          seletor de sessão
```

## Arquivos desta pasta

| Arquivo | O que é |
|---|---|
| `bridge_v3_sessions.py` | `Session` + `SessionManager` + `SubprocessClaudeBackend`. Multi-sessão, stdlib apenas. |
| `bridge_v3_pc.py` | Dispatcher `/pc/*`, auditoria, bloqueio destrutivo, PowerShell (screenshot, processos, input). Stdlib apenas. |
| `bridge_v3_transcript.py` | `render_transcript_html()` — página com seletor de sessão. |
| `server_v3.py` | **Esqueleto de referência executável.** Liga os 3 módulos num servidor para provar o roteamento. Não é o deploy de produção. |
| `tests/test_sessions_v3.py` | 12 testes do gerenciador (isolamento, restart, legado, turnos, JSONL, registro). |
| `tests/test_pc_v3.py` | 17 testes de `/pc/*` (exec, destrutivo, arquivos, screenshot, input, emergência). |
| `V3-INTEGRATION.md` | Como ligar os módulos no `server.py` v2 no PC, passo a passo. |
| `MIGRATION-v3.md` | Deploy no PC + rollback. |
| `DECISIONS.md` | Decisões abertas que só o João pode tomar. |

## Endpoints novos

### Sessões

| Método e rota | O que faz |
|---|---|
| `POST /sessions` `{"name","repo","model?","resume?"}` | Cria a sessão e abre o processo. 400 se nome/repo inválido ou limite atingido. |
| `GET /sessions` | Lista todas, com status de cada uma. |
| `GET /sessions/{id}/status` | Status da sessão (igual ao `/status` da v2, por sessão). |
| `POST /sessions/{id}/send` `{"text","model?","queue?"}` | Manda o brief para essa sessão. |
| `GET /sessions/{id}/events?since=&timeout=` | Long-poll só dessa sessão (com `gap` como na v2). |
| `GET /sessions/{id}/pending` | Control_requests pendentes dessa sessão. |
| `POST /sessions/{id}/respond` | Responde um pedido dessa sessão. |
| `POST /sessions/{id}/interrupt` | Interrompe o turno dessa sessão. |
| `POST /sessions/{id}/restart` | Reinicia só essa sessão; as outras continuam. |
| `POST /sessions/{id}/switch-repo` `{"path"}` | Troca o repo dessa sessão. |
| `DELETE /sessions/{id}` | Mata a sessão; o JSONL fica no disco. |
| `GET /sessions/{id}/turns` | Turnos dessa sessão. |

Legado (sem id) — `/health`, `/status`, `/send`, `/events`,
`/pending`, `/respond`, `/interrupt`, `/restart`, `/switch-repo`,
`/turns`, `/logs`, `/screenshot`, `/file` — tudo resolve para a
sessão `default`.

### PC direto (`/pc/*`)

| Método e rota | O que faz |
|---|---|
| `GET /pc/health` | Plataforma, input ligado/desligado, raízes permitidas. |
| `POST /pc/exec` `{"command","cwd?","timeout?","confirm?"}` | PowerShell. Timeout 1–300 s (padrão 60). Bloqueia padrões destrutivos salvo `confirm: true`. |
| `GET /pc/files?path=` | Lista diretório (só dentro das raízes permitidas). |
| `GET /pc/file?path=` | Lê arquivo (texto ou base64, até 1 MB). |
| `POST /pc/file` `{"path","content","encoding?"}` | Escreve arquivo (atômico, via .tmp + replace). |
| `GET /pc/processes?filter=` | Lista processos (nome, pid, linha de comando). |
| `POST /pc/open` `{"path"}` | Abre app/arquivo com o programa padrão. |
| `GET /pc/screenshot?monitor=all\|0\|1...` | PNG por monitor, em `screenshots/`. |
| `POST /pc/input` `{"kind":"key"\|"text"\|"mouse",...,"confirm":true}` | Mouse/teclado. **Ligado por padrão** (decisão 4); exige `"confirm": true` (ver Segurança). |
| `POST /pc/emergency-stop` `{"confirm":true,"action":"stop"\|"clear"}` | Mata todas as sessões e trava a abertura de novas (até `clear`). |
| `GET /pc/audit?lines=` | Cauda da auditoria. |

## Segurança (o que não mudou e o que mudou)

- **Não mudou:** bind só no IP Tailscale, sem token (decisão
  deliberada da v2: numa tailnet de um usuário, o token cria um
  problema de bootstrap maior que o risco que fecha). Ver DECISIONS.md
  para reavaliar.
- **Exec:** `cwd` tem que estar dentro das raízes permitidas; padrões
  destrutivos óbvios (`Remove-Item -Recurse`, `rd /s`, `format`,
  `diskpart`, `shutdown`, `reg delete`, ...) são recusados salvo
  `"confirm": true` explícito no pedido. **Decisão 2 do João
  (2026-12-08): qualquer PowerShell, comando total do PC** — as
  chamadas da Muse sempre trazem `"confirm": true`; a trava só segura
  o acidente (pedido sem `confirm` que case um padrão destrutivo).
- **Arquivos:** só dentro das raízes permitidas (padrão: pasta do
  usuário + repos das sessões + TEMP). Nunca `C:\Windows`, System32,
  Program Files ou raiz de unidade. Escrita atômica.
- **Input:** **ligado por padrão (decisão 4 do João, 2026-12-08:
  controle total do PC)**. Exige `"confirm": true` em cada pedido.
  Para desligar: `BRIDGE_PC_INPUT_ENABLED=0` no servidor.
- **Auditoria:** toda chamada `/pc/*` (inclusive as recusadas) vai
  para `pc-audit.jsonl`, que este módulo nunca apaga.
- **Emergência:** `POST /pc/emergency-stop` mata as sessões, grava
  `emergency-stop.json` e trava `create` até `clear`.

## Configuração (variáveis de ambiente)

| Variável | Padrão | Efeito |
|---|---|---|
| `BRIDGE_PORT` | `8000` | Porta HTTP. |
| `BRIDGE_DIR` | `~/.muse-bridge` (v2) / `~/.muse-bridge-v3` (esqueleto) | Estado, JSONL, auditoria. |
| `BRIDGE_MAX_SESSIONS` | `4` | Teto de sessões simultâneas (decisão 1: manter 4). |
| `BRIDGE_PC_INPUT_ENABLED` | `1` | `0` desliga mouse/teclado (decisão 4: ligado por padrão). |
| `BRIDGE_PC_ALLOW_NON_WINDOWS` | `0` | `1` deixa `/pc/*` rodar fora do Windows (só para testes). |
| `CLAUDE_EXE` | `~/.local/bin/claude.exe` | CLI do Claude Code. |
| `BRIDGE_V3_FAKE_CLAUDE` | `0` | `1` no esqueleto: backend falso (testes no Linux). |

## Divergências encontradas (v2 atual x cópia local x vivo)

Verificado em 2026-12-08 via conector GitHub (repo `Joaozinm/muse-bridge`,
HEAD `7368110fa249e2622c178809426c74632f0fdd17`, merge do PR #4,
Fase A, 2026-11-11):

- **GitHub HEAD:** `server.py` com 1.840 linhas / 77.950 bytes
  (sha256 `3406dbb2ed31…`), com tracking de turnos, vigia
  (silêncio 120/300 s, teto 45 min, MCP 30/120 s), política de
  elicitation, checagem de login (`claude auth status`), modelo por
  turno com fallback, estado persistente com `--resume`, rotação de
  JSONL, `/file`, `/turns`, `/interrupt`. Testes em `tests/`
  (`test_eventlog`, `test_file`, `test_model`, `test_policy`,
  `test_turn`, `verify_ponte.py`).
- **Cópia local** `~/workspace/muse-bridge/server.py`: 607 linhas
  (sha256 `f58a4b4c…`), docstring "versão enxuta", sem tracking de
  turno, sem login check, sem elicitation — **desatualizada** em
  relação ao GitHub. Não usar como base.
- **Servidor vivo no PC:** não foi comparado byte a byte (a tarefa
  proíbe tocar na ponte viva; o endpoint `/file` só serve arquivos
  do repo, não o `server.py` da ponte). Pelos sintomas (turno 80
  rodando, login check ativo) ele tem pelo menos as funções da
  Fase A. **Antes do deploy, conferir no PC o hash do `server.py`
  vivo contra o HEAD do GitHub** — ver MIGRATION-v3.md, passo 1.
  Se o vivo divergir do GitHub, o deploy precisa partir do arquivo
  vivo, não do GitHub.

## Integração feita (2026-12-08, no PC)

- **Base:** o `server.py` VIVO (o que a tarefa MuseBridge roda), não o da
  main. Ele divergia do GitHub main (`7368110fa`, 1.840 linhas): o vivo é o
  commit `2c0d1f4` da branch `muse/fase-b-passo9` (Fase B, passo 9, 2.083
  linhas, com `/pipeline`, orçamento e gates). Esse commit foi trazido para
  esta branch (cherry-pick) antes do transplante.
- **`server.py` v3:** todo o estado global da v2 virou estado da
  `BridgeSession` (subclasse da `Session`): eventos/JSONL com rotação,
  pendentes + política de elicitation, turnos/vigia/custo, orçamento e
  gates, modelo com fallback, login (cache por sessão), `state.json` por
  sessão, processo + locks. Um `SPAWN_LOCK` global serializa o spawn de
  qualquer sessão. `BridgeManager` (subclasse do `SessionManager`) abre a
  sessão nova fora do lock do gerenciador. Um único vigia itera as sessões.
- **Arquivos da default:** `sessions/default/` (events, partial, state,
  stderr). Na partida, a default lê também o `events.jsonl`/
  `events-partial.jsonl` e o `state.json` da raiz (só leitura: migração),
  então o `seq` continua e a sessão retoma com `--resume`. A v3 não escreve
  nos arquivos da v2 na raiz. `turnos/` da default continua na raiz.
- **Legado:** todos os endpoints sem id resolvem para a `default`; `/status`
  no formato da v2; `/health` ganha `version` e `sessions`; `/screenshot`
  vem de `/pc/screenshot?monitor=all` (primeiro PNG). `DELETE` da
  `default` é recusado (400).
- **Correção em `bridge_v3_pc.py`:** com `-Command`, os argumentos extras
  não chegavam em `$args` (o screenshot falhava com "Value cannot be null");
  agora o script vira `& { ... }` e cada argumento vai como token literal
  (`ps_arg`). Vale para screenshot, mouse e SendKeys. O `take_screenshot` da
  v2 tinha o mesmo padrão.
- **Testes da v2 adaptados só no acesso ao estado** (`server.X` →
  `S.X`, com `S = server.default_session()`); nenhuma asserção mudou.
  `tests/verify_ponte.py` lê o `state.json`/rotação em `sessions/default/`.
  Teste novo: `tests/test_server_v3.py` (Handler real + backend falso).

## Testes (nesta VM Linux)

```
cd ~/workspace/bridge-v3
python3 -m py_compile bridge_v3_sessions.py bridge_v3_pc.py \
    bridge_v3_transcript.py server_v3.py \
    tests/test_sessions_v3.py tests/test_pc_v3.py
python3 -m unittest discover -s tests -t . -v
```

Smoke test ao vivo do esqueleto (backend falso):

```
BRIDGE_V3_FAKE_CLAUDE=1 BRIDGE_DIR=/tmp/v3-demo-bridge BRIDGE_PORT=8123 \
  timeout 60 python3 server_v3.py /tmp/v3-demo-repo 127.0.0.1
curl http://127.0.0.1:8123/health
curl -X POST http://127.0.0.1:8123/sessions \
  -d '{"name":"mmorpg","repo":"/tmp/v3-demo-repo"}'
curl -X POST http://127.0.0.1:8123/sessions/mmorpg/send \
  -d '{"text":"ola"}'
curl "http://127.0.0.1:8123/sessions/mmorpg/events?since=0&timeout=2"
```

Resultados deste turno: `py_compile` OK (sem SyntaxWarning);
**29/29 testes passando** (12 de sessões + 17 de `/pc/*`);
smoke test ao vivo OK — sessão `mmorpg` criada ao lado da
`default`, eventos isolados (a `default` só viu o próprio `init`),
`send` com eco + `result`, `/pc/health` e `/transcript` com seletor
respondendo.

### O que NÃO dá para testar sem Windows

- Spawn real do `claude.exe` e o stream-json de verdade (só com o
  backend falso aqui; o `SubprocessClaudeBackend` só foi revisado,
  não executado).
- Screenshot real, `SendKeys`/mouse, `Get-CimInstance`, `Start-Process`
  (os trechos PowerShell foram validados por inspeção + testes com
  runner falso; no PC, rodar o smoke test de MIGRATION-v3.md).
- A Scheduled Task, o bind no IP Tailscale e o `SO_EXCLUSIVEADDRUSE`.
- A integração com a v2 (vigia, elicitation, login check por sessão)
  — depende do transplante.
