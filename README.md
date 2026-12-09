# Lakehouse F1 - Medallion Architecture Pipeline

Pipeline de engenharia de dados usando arquitetura Medallion (Bronze → Silver → Gold) em Databricks para análise de dados de Fórmula 1 de 2025.

## Fonte de Dados

- **API:** OpenF1 (https://openf1.org)
- **Autenticação:** Sem chave de API (plano gratuito)
- **Limites:** 3 req/s, 30 req/min
- **Endpoints utilizados:** sessions, drivers, stints, laps

## Pergunta de Negócio

**Quantas voltas cada piloto completou em cada composto de pneu em cada corrida de 2025?**

Objetivo: Contar, por piloto e por corrida, quantas voltas foram dadas em cada composto (SOFT, MEDIUM, INTERMEDIATE, HARD).

## Arquitetura

### Bronze (Dados Brutos)
Dados brutos da API com colunas de controle: _ingerido_em (data de modificação do arquivo de origem) e _arquivo (caminho do arquivo de origem para rastreabilidade).

| Tabela | Grão | Registros |
|--------|------|-----------|
| `sessions_raw` | Uma linha por sessão | 24 |
| `drivers_raw` | Uma linha por driver por sessão | 479 |
| `stints_raw` | Uma linha por stint | 1.318 |
| `laps_raw` | Uma linha por volta | 26.265 |

### Silver (Dados Transformados)
Dados enriquecidos com regras de qualidade e validação.

| Tabela | Grão | Coluna-chave | Registros |
|--------|------|--------------|-----------|
| `voltas` | Uma volta de piloto em uma corrida | (session_key, driver_number, lap_number) | 26.265 |

**Regras de Qualidade (coluna `dq_flag`):**
- `volta_sem_stint` (40 violações): volta sem stint associado
- `lap_number_invalido` (0): volta com number < 1
- `compound_invalido` (0): composto fora dos valores observados

**Dados válidos:** 26.225 voltas (dq_flag IS NULL)

### Gold (Tabelas Analíticas)
Agregações prontas para análise de negócio.

| Tabela | Dimensões | Métrica | Baseado em |
|--------|-----------|---------|-----------|
| `voltas_por_composto_piloto` | ano, corrida (país), driver, composto | Voltas, Stints | 26.225 voltas válidas |
| `voltas_por_composto_equipe` | ano, equipe, composto | Voltas | 26.225 voltas válidas |

## Decisões Arquiteturais

| Aspecto | Decisão | Justificativa |
|--------|---------|---------------|
| **Grão** | Uma linha por volta de piloto em corrida | Permite análise flexível em qualquer nível de agregação |
| **Chave** | (session_key, driver_number, lap_number) | Identifica unicamente cada volta |
| **Versão** | _ingerido_em (timestamp de modificação do arquivo) | _ingerido_em = _metadata.file_modification_time (data de modificação do arquivo JSON no volume). API não possui campo de atualização; versiona apenas por ingestão |
| **Escopo** | 2025, sessões do tipo Race | Requisito do projeto |
| **Overlap de stints** | Usar primeiro stint (menor stint_number) | 1 volta caía em 2 stints; escolha do primeiro resolve ambiguidade |
| **Voltas sem stint** | Excluir de Gold (dq_flag ≠ NULL) | 40 voltas sem stint são dados incompletos |

## Como Reproduzir

### Pré-requisitos
- Databricks CLI instalado
- Credentials configuradas (`databricks auth`)
- Projeto clonado

### 1. Validar Bundle
```bash
databricks bundle validate -t dev -p lakehouse
```
Esperado: `Validation OK!`

### 2. Deploy
```bash
databricks bundle deploy -t dev -p lakehouse
```

### 3. Executar Pipeline
```bash
databricks bundle run pipeline_f1 -t dev -p lakehouse
```

**Parâmetros:**
- `ano`: Ano das corridas (default: 2025)
- `extrair`: Extrair novos dados da API? "sim" ou "nao" (default: "nao")

## Pipeline

```
setup (00_setup.py)
  ↓ (cria catálogo f1 e schemas)
  ↓
bronze (bronze_openf1.py)
  ↓ (extrai de OpenF1, pausa 2.1s entre req, retry em 429/5xx)
  ↓
silver (03_silver.py)
  ↓ (JOIN com regras de qualidade, resolve overlaps, MERGE idempotente)
  ↓
gold (04_gold.py)
  ↓ (agregações por piloto/equipe/composto)
  ↓
Tabelas analíticas prontas para BI
```

## Resultados (Contagens de Referência)

**Bronze (Dados Brutos):**
- sessions_raw: 24 registros
- drivers_raw: 479 registros
- stints_raw: 1.318 registros
- laps_raw: 26.265 registros

**Silver (Dados Validados):**
- voltas: 26.265 registros
  - Válidas (dq_flag IS NULL): **26.225**
  - Sem stint (dq_flag = 'volta_sem_stint'): 40

**Compostos Encontrados:**
- HARD: 410 stints
- INTERMEDIATE: 142 stints
- MEDIUM: 549 stints
- SOFT: 217 stints

**Gold (Dados para Análise):**
- voltas_por_composto_piloto: derivadas de 26.225 voltas válidas
- voltas_por_composto_equipe: derivadas de 26.225 voltas válidas

## Estrutura do Projeto

```
lakehouse-f1/
├── notebooks/
│   ├── 00_setup.py              # Setup: cria catálogo e schemas
│   ├── bronze_openf1.py         # Bronze: ingestão da API
│   ├── 03_silver.py             # Silver: transformação e validação
│   └── 04_gold.py               # Gold: agregações de negócio
├── docs/
│   └── decisoes.md              # Decisões arquiteturais (detalhado)
├── databricks.yml               # Configuração do bundle
└── README.md                    # Este arquivo
```

## Configuração Unity Catalog

- **Catalog:** f1
- **Schemas:** bronze, silver, gold
- **Volume:** f1.bronze.landing (armazena JSONs brutos)

## Idempotência (MERGE)

A carga na silver usa MERGE idempotente na chave (session_key, driver_number, lap_number) com versionamento em _ingerido_em.

| Execução | numTargetRowsInserted | numTargetRowsUpdated | Status |
|----------|----------------------|---------------------|--------|
| 1 | 26.265 | 0 | Carga inicial |
| 2 | 0 | 0 | Idempotência verificada |
| 3 | 0 | 0 | Idempotência verificada |

Resultado esperado: executar múltiplas vezes com os mesmos dados = **0 linhas afetadas**.

## Notas

- **Coluna corrida (Gold):** usa country_name de sessions_raw (Brasil, Itália, EUA, etc.). Em 2025, Itália (Imola e Monza) e EUA (Austin, Miami e Las Vegas) compartilham o mesmo rótulo de país. Use session_key para identificação única de etapa.
- **Voltas sem stint:** rastreadas com `dq_flag = 'volta_sem_stint'` em silver.voltas (40 registros), permitindo auditoria posterior
- **Reconstruir sem consumir API:** execute com `extrair=nao` (padrão) para reconstruir Silver/Gold a partir dos JSONs existentes
- **Versionamento (MERGE):** usa _ingerido_em como versão. Nas execuções verificadas (versões 1 a 3), não houve alteração em voltas existentes; Nas execuções verificadas (versões 1 a 3), não houve alteração em voltas existentes. O MERGE insere linhas novas e atualiza as existentes quando _ingerido_em é mais recente; esse caminho de atualização ainda não foi testado.

---

Para mais detalhes técnicos, veja [docs/decisoes.md](docs/decisoes.md).
