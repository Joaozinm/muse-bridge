# Decisões — TODAS DECIDIDAS pelo João em 2026-12-08 01:52 EST

As 9 perguntas abertas da v3 foram respondidas pelo João na mensagem
de 2026-12-08 01:52 EST ("pode transplantar o server.py v2 como base
da v3" + as 9 decisões numeradas). Nada aqui está mais em aberto.

## 1. Quantas sessões simultâneas? — DECIDIDA: manter 4

- João: "Pode manter 4".
- Implementado: `MAX_SESSIONS_DEFAULT = 4` (`BRIDGE_MAX_SESSIONS`, padrão 4).
- Nenhuma mudança de código.

## 2. Escopo do `/pc/exec` — DECIDIDA: qualquer PowerShell, comando total

- João: "Qualquer powershell, voce tem comando total do meu pc".
- Implementado: qualquer comando PowerShell; a lista curta de padrões
  destrutivos só bloqueia quando o pedido NÃO traz `"confirm": true`.
  As chamadas da Muse sempre trazem `"confirm": true` — é assim que o
  comando total dela funciona sem tirar a trava de segurança contra
  acidente (um pedido sem `confirm` que case um padrão destrutivo
  continua sendo recusado com 403).
- Nenhuma mudança de código; documentado aqui e no README-v3.md.

## 3. Token de autenticação — DECIDIDA: sem token por enquanto

- João: "Por enquanto sem token, vamos deixar estavel".
- Implementado: continua tailnet-only, bind só no IP Tailscale, igual à v2.
- Reavaliar depois da v3 estável (ponto de implementação: um `if` no
  início do `Handler`, validando o header antes de rotear).

## 4. Entrada de mouse/teclado — DECIDIDA: incluir, controle total

- João: "Incluir mouse/teclado, assim voce vai ter total controle sobre o pc".
- Mudança aplicada em 2026-12-08: `PcConfig` passa a ler
  `BRIDGE_PC_INPUT_ENABLED` com padrão `"1"` (antes `"0"`).
  Cada pedido de `/pc/input` continua exigindo `"confirm": true`.
  Para desligar: `BRIDGE_PC_INPUT_ENABLED=0` no servidor.
- Teste novo: `test_input_enabled_by_default_decision_4` em
  `tests/test_pc_v3.py` (padrão ligado; `0` desliga).
- Lembrete: a tarefa roda na sessão do usuário (logon), então o input
  chega na tela real — mas se a tela estiver bloqueada, não funciona.

## 5. Raízes permitidas — DECIDIDA: como implementado, está bom

- João: "O implementado ta bom".
- Implementado: pasta do usuário + repos das sessões + TEMP.
  Nunca `C:\Windows`, System32, Program Files ou raiz de unidade.
- Nenhuma mudança de código.

## 6. Sessões: nomes e default — DECIDIDA: manter `default`

- João: "Mantem default".
- Implementado: nomes `[a-z0-9_-]` até 32 chars; a sessão `default` é
  a dos endpoints legados.
- Nenhuma mudança de código.

## 7. Parada de emergência — DECIDIDA: como implementado, está bom

- João: "Ta bom assim".
- Implementado: mata as sessões Claude e trava `create` até `clear`.
  Não mata outros processos, não desliga o PC, não para a tarefa.
- Nenhuma mudança de código.

## 8. Quando fazer o deploy? — DECIDIDA: pode fazer o deploy já

- João: "Pode fazer o deploy já".
- Execução: ver MIGRATION-v3.md. O deploy SÓ acontece com os testes
  verdes E nenhum turno em voo (`turn_in_flight` false no `/status`),
  porque o deploy mata o processo do Claude e o turno em voo morre
  junto. Em 2026-12-08 ~01:52 EST o turno 81 do Nootrie estava em voo
  — o deploy aguarda a janela. Além disso, neste turno o transplante
  foi BLOQUEADO por uma checagem de risco de execução do ambiente
  sobre o conteúdo do repo (ver README-v3.md, "O que falta") — o
  deploy depende do desbloqueio do transplante.

## 9. O que acontece com a esteira do Nootrie? — DECIDIDA: como implementado

- João: "O implementado ta bom".
- Implementado: nada muda — endpoints legados resolvem para a
  `default`, mesmos códigos de erro, mesmo `/status`. A esteira
  continua mandando `/switch-repo` (que agora reinicia só a `default`).
- Nenhuma mudança de código.
