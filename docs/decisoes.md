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

## Qualidade de dados - Camada Bronze
- **Duplicatas em laps:** Nenhuma combinação de (session_key, driver_number, lap_number) repetida.
- **Overlaps de stints:** 1 volta (session_key=9693, driver_number=30, lap_number=2) cai em dois stints (stint_numbers=[2,4]).
  - Causa: stints se sobrepõem na faixa de lap_number.
  - Resolução: usar o primeiro stint (menor stint_number) na camada silver.
  - Lógica: `ROW_NUMBER() OVER (PARTITION BY session_key, driver_number, lap_number ORDER BY stint_number ASC)` e filtrar rank=1.

## Camada Silver - Tabela voltas
- **Grão:** uma linha por volta de piloto em corrida (session_key, driver_number, lap_number).
- **Colunas:** todas de laps_raw + compound e stint_number de stints_raw.
- **Regras de qualidade (dq_flag):**
  - volta_sem_stint: 40 violações (driver sem stint associado)
  - lap_number_invalido: 0 violações
  - compound_invalido: 0 violações
- **Carga:** MERGE idempotente na chave (session_key, driver_number, lap_number), com versionamento em _ingerido_em.
- **Validação:**
  - 26.225 voltas válidas, 40 inválidas = 26.265 total
  - Compounds válidos: HARD (410), INTERMEDIATE (142), MEDIUM (549), SOFT (217)
  - 1 volta com overlap resolvida (mesma compound em ambos stints → sem impacto)
  - MERGE idempotente: 0 linhas afetadas na segunda execução

## Camada Gold - Tabelas de agregação
- **gold.voltas_por_composto_piloto:** contagem de voltas por piloto, corrida e composto.
  - Colunas: session_key, ano, corrida (country_name), driver_number, piloto (name_acronym), composto, voltas, stints.
  - Corrida = país da etapa (country_name de sessions_raw, não session_name).
- **gold.voltas_por_composto_equipe:** contagem de voltas por equipe e composto.
  - Colunas: ano, equipe (team_name de drivers_raw), composto, voltas.
  - Equipe obtida usando chave (session_key, driver_number).
- **Filtro:** apenas voltas com dq_flag IS NULL (exclui 40 voltas sem stint).
- **Conferência:** SUM(voltas) em gold.voltas_por_composto_piloto = SUM(voltas) em gold.voltas_por_composto_equipe = 26.225 (voltas válidas em silver).

## Tratamento de dados incompletos
- **40 voltas sem stint:** voltas em laps_raw que não caem em nenhum stint de stints_raw.
  - Causa: driver entrou na sessão mas não completou stint registrado, ou falha de dados da API.
  - Decisão: excluir de gold (WHERE dq_flag IS NULL).
  - Rastreabilidade: coluna dq_flag = 'volta_sem_stint' em silver.voltas.

## Contagens de referência (execução de validação)
- sessions_raw: 24 linhas
- drivers_raw: 479 linhas
- stints_raw: 1.318 linhas
- laps_raw: 26.265 linhas
- silver.voltas: 26.265 linhas (100% das laps preservadas)
  - 26.225 voltas válidas (dq_flag IS NULL)
  - 40 voltas sem stint (dq_flag = 'volta_sem_stint')
- gold.voltas_por_composto_piloto: derivadas de 26.225 voltas válidas