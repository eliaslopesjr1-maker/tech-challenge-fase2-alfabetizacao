# Tech Challenge Fase 2 - Pipeline de Dados sobre Alfabetização no Brasil

## 1. Contexto do problema

A alfabetização das crianças até o final do 2º ano do ensino fundamental é uma meta nacional do governo brasileiro (Compromisso Nacional Criança Alfabetizada), com objetivo de que todas as crianças estejam alfabetizadas até 2030.

Para medir isso, o INEP criou o **Indicador Criança Alfabetizada**, baseado em uma nota de corte de 743 pontos na escala do Saeb. Esse indicador mostra o percentual de crianças que atingiram o nível esperado de leitura e escrita.

O problema é que esse indicador sozinho não conta toda a história. Para entender por que algumas regiões têm resultado melhor que outras, é preciso cruzar esse indicador com outras informações, como dados de município, metas por estado e dados de desempenho dos alunos.

## 2. O desafio

Este projeto simula o trabalho de um time de engenharia de dados que precisa juntar várias fontes de dados públicas sobre alfabetização, organizá-las e deixá-las prontas para análise, seguindo boas práticas de mercado.

## 3. Arquitetura da solução

O projeto segue a **Arquitetura Medalhão**, um padrão comum em engenharia de dados que organiza a informação em três camadas, cada uma mais "limpa" que a anterior:

- **Bronze**: dados exatamente como vieram da fonte, sem alteração. Serve como cópia de segurança e histórico.
- **Silver**: dados limpos, com nomes e tipos padronizados, sem duplicidade e já cruzados entre as tabelas.
- **Gold**: dados finais, prontos para gráficos, dashboards e modelos de machine learning.

### Origem dos dados

Os dados vêm da plataforma [Base dos Dados](https://basedosdados.org/), que disponibiliza os dados do INEP no Google BigQuery, dentro do conjunto `br_inep_avaliacao_alfabetizacao`.

| Tabela do desafio | Nome técnico | Tamanho aproximado |
|---|---|---|
| UF | `uf` | 145 linhas |
| Meta Alfabetização Brasil | `meta_alfabetizacao_brasil` | 3 linhas |
| Meta Alfabetização por UF | `meta_alfabetizacao_uf` | 81 linhas |
| Meta Alfabetização por Município | `meta_alfabetizacao_municipio` | ~10.700 linhas |
| Município | `municipio` | ~24.000 linhas |
| Dados de alunos | `alunos` | ~3,9 milhões de linhas |

Além dessas, o conjunto `br_bd_diretorios_brasil` fornece tabelas de referência (`uf` e `municipio`) com nome oficial, região e outras informações de cadastro, usadas para enriquecer os dados na camada Silver.

**Como os dados são obtidos:**
- As tabelas menores (metas, município, UF) podem ser baixadas diretamente pelo site da Base dos Dados.
- A tabela `alunos`, por ser grande, é acessada de forma gratuita via Google BigQuery (é necessário um projeto gratuito no Google Cloud), usando o cliente oficial `google-cloud-bigquery` autenticado com uma service account (o pacote `basedosdados` foi testado primeiro, mas exige login interativo no navegador, o que não funciona rodando como Job no Databricks).

**Atenção ao integrar as tabelas**: a coluna que identifica o estado tem nomes diferentes dependendo da tabela (`sigla_uf` nas tabelas de alfabetização, `sigla` no diretório de UF). Essa padronização de nomes é feita na camada Silver, antes de juntar as tabelas.

### Ingestão híbrida (batch + streaming)

- **Batch** (`src/bronze/ingestao_bronze.py`): usado para os dados históricos (metas, município, UF, alunos), que mudam pouco. Baixa a tabela inteira da Base dos Dados de tempos em tempos.
- **Streaming** (`src/bronze/simulador_eventos_streaming.py` + `src/bronze/ingestao_streaming.py`): como a fonte original é um dataset histórico (sem atualização ao vivo), a chegada de novos dados em tempo quase real é simulada - um notebook gera arquivos representando novas medições de desempenho, e outro processa cada arquivo novo automaticamente usando o Auto Loader do Databricks, sem reprocessar o que já foi lido antes.
- A camada Silver (`src/silver/tratamento_silver.py`) une os alunos do batch com os do streaming antes de aplicar as regras de tratamento - é essa união que faz o resultado da Gold refletir tanto o histórico quanto as medições mais recentes.

### Diagrama da pipeline

```mermaid
flowchart LR
    subgraph Fontes["Fontes de dados"]
        BD["Base dos Dados / BigQuery\n(uf, município, metas, alunos)"]
        SIM["Simulador de eventos\n(novas medições)"]
    end

    subgraph Bronze["Bronze - dados brutos"]
        B_BATCH["ingestao_bronze.py\n(batch, overwrite)"]
        B_STREAM["ingestao_streaming.py\n(Auto Loader)"]
        B_TABLES[("bronze.alfabetizacao.*")]
    end

    subgraph Silver["Silver - dados tratados"]
        S["tratamento_silver.py\nlimpeza + padronização + join\n+ checagens de qualidade"]
        S_TABLES[("silver.alfabetizacao.*")]
    end

    subgraph Gold["Gold - camada analítica"]
        G["indicador_alfabetizacao_gold.py\ncálculo do indicador + comparação com metas\n+ checagens de qualidade"]
        G_TABLES[("gold.alfabetizacao.*")]
    end

    Q[("quality.alfabetizacao.relatorio_qualidade")]

    BD --> B_BATCH --> B_TABLES
    SIM --> B_STREAM --> B_TABLES
    B_TABLES --> S --> S_TABLES
    S_TABLES --> G --> G_TABLES
    S -.grava resultado.-> Q
    G -.grava resultado.-> Q

    G_TABLES --> DASH["Dashboards / análises estatísticas / modelos de IA"]
```

### Fluxo de dados

1. **Bronze**: o notebook `ingestao_bronze.py` baixa as seis tabelas do desafio (UF, Município, as três tabelas de meta e Alunos) mais as duas tabelas de diretório (nome oficial de UF/Município) direto da Base dos Dados, e grava cada uma como tabela Delta sem transformação, com colunas de controle de quando e de onde vieram. Em paralelo, `simulador_eventos_streaming.py` gera arquivos JSON simulando novas medições de desempenho numa pasta de pouso, e `ingestao_streaming.py` (Auto Loader) processa cada arquivo novo automaticamente, gravando em `bronze.alfabetizacao.alunos_streaming`.
2. **Silver**: `tratamento_silver.py` lê as tabelas da Bronze, padroniza nomes de colunas divergentes (`sigla_uf` vs `sigla`), remove duplicidade, junta UF e Município com seus diretórios, desempilha as três tabelas de meta (uma coluna por ano → uma linha por ano) e **une os dados de alunos do batch com os do streaming** antes de aplicar a regra do ponto de corte (743 pontos). No fim, roda as checagens de `quality/validacoes.py` e grava o resultado em `quality.alfabetizacao.relatorio_qualidade`.
3. **Gold**: `indicador_alfabetizacao_gold.py` calcula o indicador de alfabetização (percentual de alunos acima do ponto de corte) a partir dos alunos da Silver, agregando por município, por UF e por Brasil - como o cálculo usa a tabela de alunos já unificada, qualquer evento novo de streaming que passe pela Silver é refletido no próximo recálculo da Gold. Em seguida, compara cada indicador calculado com as metas oficiais (2024-2030), gerando a distância até cada meta da trajetória. As checagens de qualidade rodam de novo aqui, no mesmo relatório da Silver.
4. **Consumo**: as tabelas Gold (`indicador_municipio`, `indicador_uf`, `indicador_brasil`, `comparacao_meta_resultado`) ficam prontas para dashboards, análises estatísticas e como fonte de features para os modelos de IA descritos na seção 8.

## 4. Tecnologias utilizadas

| Ferramenta | Uso no projeto | Por que foi escolhida |
|---|---|---|
| Databricks | Processamento e armazenamento das camadas Bronze/Silver/Gold | Reúne processamento batch e streaming (Spark) e armazenamento em Delta Lake na mesma plataforma |
| Unity Catalog | Catálogo de dados (catálogo/schema/tabela) | Organiza Bronze/Silver/Gold/quality como catálogos separados, com controle de acesso |
| Delta Lake | Formato de armazenamento das tabelas | Permite versionamento e leitura/escrita eficiente, ideal para a Arquitetura Medalhão |
| Base dos Dados (BigQuery) | Fonte das tabelas originais do INEP | Fonte de dados oficial indicada pelo desafio |
| `google-cloud-bigquery` + service account | Consulta às tabelas da Base dos Dados a partir do Databricks | Autenticação não-interativa (sem navegador), necessária para rodar como Job - o pacote `basedosdados` não funciona nesse cenário |

## 5. Decisões arquiteturais

O detalhamento de cada decisão tomada no projeto, com a justificativa, está registrado em [`docs/architecture/decisoes.md`](docs/architecture/decisoes.md) - incluindo escolha de ferramentas, estrutura de pastas, fluxo de Git e pontos que ainda estão em aberto.

Os três principais trade-offs considerados - **batch vs. streaming**, **data lake vs. data warehouse** e **custo vs. performance** - estão detalhados na seção ["Trade-offs considerados"](docs/architecture/decisoes.md#trade-offs-considerados) desse arquivo.

## 6. Qualidade de dados

As funções de validação ficam em [`quality/validacoes.py`](quality/validacoes.py) e são chamadas pelos notebooks de Silver e Gold ao final de cada execução:

- `checar_duplicidade`: compara o total de linhas com o total de combinações distintas da chave da tabela
- `checar_valores_ausentes`: conta nulos em colunas que não deveriam ficar vazias
- `checar_chave_estrangeira`: garante que toda chave estrangeira (ex: `id_municipio` em alunos) exista na tabela de referência
- `registrar_relatorio`: grava o resultado de todas as checagens de uma execução em `quality.alfabetizacao.relatorio_qualidade` e imprime um alerta se alguma falhar

Guardar o resultado das checagens numa tabela (em vez de só imprimir no notebook) é o que permite, depois, consultar o histórico de qualidade ao longo do tempo e não só na última execução.

## 7. Monitoramento e controle de custos (FinOps)

### Monitoramento

- **Qualidade por execução**: cada rodada de Silver e Gold grava suas checagens em `quality.alfabetizacao.relatorio_qualidade` (camada, tabela, checagem, se passou, detalhe, quando rodou) - dá para consultar essa tabela para saber se uma checagem que sempre passava começou a falhar.
- **Streaming**: `ingestao_streaming.py` lê `query.recentProgress` do Auto Loader após cada execução e imprime, por lote, quantas linhas entraram e quanto tempo levou - é a métrica de **latência** e **volume processado** pedida no desafio. Como o Auto Loader guarda checkpoint, uma falha no meio do processamento não perde nem duplica evento: a próxima execução retoma de onde parou.
- **Falhas de ingestão**: no Databricks, cada notebook pode virar um Job agendado; a própria tela de Jobs do Databricks já mostra falhas e permite configurar alertas por e-mail/webhook quando uma execução falha - não foi necessário construir isso manualmente.

### FinOps

- **Formato de armazenamento**: todas as tabelas (Bronze, Silver, Gold) usam Delta Lake (Parquet + log de transações), que já traz compressão colunar e permite operações como `OPTIMIZE`/`VACUUM` para controlar o número e o tamanho dos arquivos.
- **Particionamento seletivo**: só as tabelas grandes e com uma coluna de filtro natural foram particionadas - `silver.alunos` por `ano`, `silver.metas` por `abrangencia`, `gold.indicador_municipio` e `gold.comparacao_meta_resultado` por `sigla_uf`/`abrangencia`. As tabelas de dimensão pequenas (`uf`, `municipio`, `indicador_uf`, `indicador_brasil`, com poucas dezenas ou milhares de linhas) **não** foram particionadas de propósito: em tabelas pequenas, particionar cria muitos arquivos minúsculos e piora a performance em vez de melhorar.
- **Otimização de queries (`OPTIMIZE` + `ZORDER BY`)**: `tratamento_silver.py` e `indicador_alfabetizacao_gold.py` rodam `OPTIMIZE ... ZORDER BY (id_municipio)` logo depois de escrever `silver.alunos` e `gold.indicador_municipio` - as duas tabelas onde consultas comumente filtram/juntam por município. No volume atual (poucos milhões de linhas, tabelas já compactas em 1-2 arquivos), o próprio Databricks decide que não há nada a reorganizar (`numFilesAdded: 0`) - o comando já está no pipeline e passa a ter efeito real conforme a tabela cresce, sem custo de execução desperdiçado hoje.
- **Ingestão em lote com `overwrite` total**: a tabela `alunos` (maior fonte, ~3,9 milhões de linhas) é um recorte de uma pesquisa já concluída (Alfabetiza Brasil 2023), não um dado que cresce a cada execução - por isso o custo de baixar e sobrescrever tudo de novo é aceitável mesmo rodando o Bronze periodicamente. Se essa tabela passasse a crescer continuamente, a ingestão deveria migrar para um modelo incremental (ex: filtrando por uma coluna de atualização) para não pagar o custo de reprocessar tudo a cada execução.
- **BigQuery gratuito**: o acesso à Base dos Dados usa o modo Sandbox do BigQuery (1 TB de consulta grátis por mês), suficiente para o volume deste desafio sem custo de nuvem na origem dos dados - ver `docs/architecture/decisoes.md`.
- **Cluster sob demanda**: os notebooks foram desenhados para rodar como Jobs (não como cluster interativo o tempo todo) - um Job do Databricks sobe o cluster só para durar a execução e desliga sozinho ao final, evitando pagar por computação ociosa.

### Estimativa de custo

Considerando o volume deste desafio (a tabela `alunos`, maior fonte, tem ~3,9 milhões de linhas / poucos GB) e uma rotina de execução leve (Bronze e Silver uma vez por dia, streaming a cada poucos minutos), o custo mensal estimado fica concentrado no cluster do Databricks:

| Item | Estimativa | Por quê |
|---|---|---|
| Consulta ao BigQuery (Base dos Dados) | R$ 0 | Dentro do 1 TB gratuito/mês do modo Sandbox |
| Cluster Job (Bronze + Silver + Gold, ~15-30 min/dia num cluster pequeno) | baixo (poucas dezenas de R$/mês) | Cluster sobe só durante a execução do Job e desliga sozinho ao final - não há custo de cluster ocioso |
| Cluster do streaming (`trigger(availableNow=True)`, executado periodicamente) | baixo, semelhante ao batch | Mesma lógica: processa o que chegou e encerra, em vez de manter um cluster ligado 24/7 esperando eventos |
| Armazenamento Delta (Bronze + Silver + Gold) | muito baixo (poucos GB) | Parquet com compressão colunar; volume do desafio é pequeno para padrões de Big Data |

O maior alavancador de custo, se o projeto crescesse, seria trocar o `trigger(availableNow=True)` por um streaming contínuo (cluster ligado o tempo todo) - por isso essa troca foi citada como opção no notebook de streaming, mas não foi a escolhida por padrão.

## 8. Aplicação em Inteligência Artificial

As tabelas da camada Gold (`indicador_municipio`, `comparacao_meta_resultado`) já têm o formato de tabela de features - uma linha por município/ano, com taxa de alfabetização calculada, distância até a meta e localização - e podem ser usadas como base para:

- Modelos de predição de alfabetização: prever o risco de um município não atingir a meta de 2030, usando `comparacao_meta_resultado` como rótulo (`atingiu_meta`) e enriquecendo com dados socioeconômicos externos (Censo Escolar, IBGE) como features
- Análise de desigualdade educacional: comparar `taxa_alfabetizacao_calculada` entre regiões/UFs (`indicador_uf`) para identificar padrões de disparidade
- Apoio a políticas públicas baseadas em dados: priorizar investimento nos municípios com maior `diferenca_percentual` negativa em relação à meta

## 9. Estrutura do repositório

```
├── src/
│   ├── bronze/     # ingestão dos dados brutos (batch e streaming)
│   ├── silver/     # limpeza, padronização e integração das tabelas
│   └── gold/       # cálculo do indicador e comparação com as metas
├── quality/        # funções de validação de qualidade, usadas pela Silver e pela Gold
├── docs/
│   └── architecture/  # documentação da arquitetura e decisões técnicas
└── notebooks/      # notebooks de exploração dos dados
```

## 10. Como o Git foi usado neste projeto

- A branch `main` contém sempre a versão estável do projeto
- Novas funcionalidades são feitas em branches separadas (ex: `feature/ingestao-bronze`)
- Mudanças são integradas à `main` por Pull Request, com descrição do que foi feito
