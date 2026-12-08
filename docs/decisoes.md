# Decisões do projeto lakehouse-f1

## Fonte de dados
- API: OpenF1 (https://openf1.org), sem chave, plano gratuito (3 req/s e 30 req/min).
- Escolhida em relação a API-Futebol, NFL SportsData e API-Football, pelo acesso gratuito sem cota restrita.
- Endpoints usados: sessions, drivers, stints e laps.

## Escopo
- Temporada 2025, apenas sessões do tipo Race.
- Objetivo: contar, por piloto e por corrida, quantas voltas foram dadas em cada composto de pneu.

## Camada Bronze
- Uma linha por registro retornado pela API, sem transformações de negócio.
- Dados brutos gravados em JSON no volume `f1.bronze.landing`, em `<endpoint>/ano=<ano>/session_key=<key>/data.json`.
- Versão de ingestão (`_ingerido_em`) é a data de modificação do arquivo de origem, obtida por `_metadata.file_modification_time`.
- Coluna `_arquivo` guarda o caminho do arquivo de origem, para rastreabilidade.
- Escrita em modo overwrite: reexecutar o job não duplica linhas.
- Extração desligada com `extrair=nao`, para reconstruir as tabelas sem consumir cota da API.

## Problemas encontrados e correções
- Leitura com glob `**/*.json` não encontrava arquivos em profundidade de dois níveis. Corrigido com `recursiveFileLookup` sobre a pasta do endpoint.
- Bloco `try/except` escondia erros e fazia o job parecer bem-sucedido. Removido, para que falhas apareçam como falha do job.
- Base URL da API estava com `/v1` duplicado. Corrigido para `https://api.openf1.org`.

## Contagens de referência (execução de validação)
- sessions_raw: 24 linhas
- drivers_raw: 479 linhas
- stints_raw: 1.318 linhas
- laps_raw: 26.265 linhas