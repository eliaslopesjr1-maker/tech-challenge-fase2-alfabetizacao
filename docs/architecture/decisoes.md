# Decisões técnicas do projeto

Este arquivo registra as principais decisões tomadas durante o desenvolvimento, com o motivo de cada uma. Serve como referência para a documentação final e para a apresentação em vídeo.

## Nuvem e ferramentas

**Decisão**: usar Databricks (workspace hospedado na AWS, região `us-east-2`) com Unity Catalog.

**Por quê**: o Databricks já oferece de forma nativa os três pilares que o desafio pede - armazenamento em formato Delta (bom para a Arquitetura Medalhão), processamento em lote e em streaming na mesma plataforma (Spark Structured Streaming), e um catálogo de dados (Unity Catalog) para organizar as camadas Bronze, Silver e Gold com controle de acesso. A nuvem por trás do Databricks (AWS, neste caso) é praticamente transparente para o código - a arquitetura da solução não muda se o workspace estivesse na Azure.

## Fonte de dados

**Decisão**: os dados vêm da plataforma Base dos Dados, que disponibiliza as tabelas do INEP no Google BigQuery.

**Tabelas usadas** (dataset `br_inep_avaliacao_alfabetizacao` no BigQuery):
- `uf`, `municipio`, `meta_alfabetizacao_brasil`, `meta_alfabetizacao_uf`, `meta_alfabetizacao_municipio`, `alunos`

**Tabelas complementares** (dataset `br_bd_diretorios_brasil`), usadas para enriquecer os dados com nome oficial de município/UF:
- `uf`, `municipio`

**Como é acessado**: cliente oficial `google-cloud-bigquery`, autenticado com uma service account do GCP (ver seção "Teste de ponta a ponta" mais abaixo - o pacote `basedosdados` foi tentado primeiro, mas não funciona sem navegador, o que inviabiliza rodar como Job no Databricks). As tabelas pequenas (metas, município, UF) também podem ser baixadas direto pelo site da Base dos Dados, sem custo. A tabela `alunos`, por ser grande (quase 4 milhões de linhas), exige um projeto do Google Cloud para ser consultada via BigQuery.

**Ponto de atenção identificado**: a coluna que representa a sigla do estado tem nomes diferentes entre as tabelas (`sigla_uf` nas tabelas de alfabetização, `sigla` no diretório de UF). Essa diferença precisa ser corrigida na camada Silver antes de juntar as tabelas.

## Trade-offs considerados

**Batch vs. streaming**: os dois são usados, cada um onde faz sentido, em vez de escolher só um. As seis tabelas do desafio (UF, município, metas, alunos) mudam pouco e não têm uma fonte viva - batch (`ingestao_bronze.py`) é mais simples e mais barato para esse caso: reprocessar tudo de tempos em tempos é barato porque o volume é pequeno. Já a chegada de novas medições de desempenho é simulada via streaming (Auto Loader) para demonstrar ingestão quase em tempo real, que o desafio pede explicitamente. O custo do streaming é maior complexidade (checkpoint, schema evolutivo, um Volume a mais) - só vale a pena porque o requisito pede essa capacidade, não porque os dados exigem.

**Data lake vs. data warehouse**: escolhido Delta Lake (lakehouse) em vez de um data warehouse tradicional dedicado. Um data warehouse teria SQL/BI mais "pronto para uso" desde o início, mas é mais rígido para dado bruto/semi-estruturado e normalmente mais caro para o volume deste desafio. O Delta Lake dá a flexibilidade de guardar o dado bruto sem esquema fixo na Bronze, evolução de schema quando necessário (ex: streaming trazendo `timestamp_evento`), e ainda assim expõe SQL completo via Unity Catalog e SQL Warehouse - na prática, o melhor dos dois mundos para a Arquitetura Medalhão, que já pressupõe camadas de refinamento progressivo (algo que um data warehouse clássico não modela bem).

**Custo vs. performance**: a escolha consistente do projeto foi priorizar custo sobre performance bruta, porque o volume (poucos milhões de linhas) e o uso (execuções periódicas, não contínuas) não justificam pagar por mais performance do que o necessário. Compute serverless que sobe só durante a execução (em vez de cluster sempre ligado), particionamento só onde realmente ajuda (ver seção de particionamento), e `trigger(availableNow=True)` no streaming (processa o que chegou e para, em vez de ficar streaming 24/7) são todas decisões que abrem mão de latência mínima em troca de custo previsível e baixo - aceitável porque nada aqui precisa de resposta em milissegundos.

## Estrutura do repositório

**Decisão**: seguir a Arquitetura Medalhão (Bronze / Silver / Gold), com uma pasta em `src/` para cada camada, mais uma pasta `quality/` separada para os scripts de validação de dados.

**Por quê**: separar por camada deixa claro em que estágio de tratamento cada parte do código atua, e facilita explicar a arquitetura tanto no README quanto no vídeo.

## Fluxo de trabalho no Git

**Decisão**: nenhum código de pipeline vai direto para a `main`. O fluxo é: criar uma branch por funcionalidade → desenvolver e commitar ali → abrir um Pull Request explicando o que foi feito → mesclar na `main`.

**Por quê**: é exatamente o que o desafio pede como evidência de boas práticas de Git, e também é como equipes reais trabalham - a `main` fica sempre com uma versão que funciona.

**Já executado**: a ingestão da camada Bronze (notebook `src/bronze/ingestao_bronze.py`) seguiu esse fluxo completo - branch `feature/ingestao-bronze` → commit → push → Pull Request #1 → merge na `main`.

## Ingestão da camada Bronze

**Decisão**: um único notebook baixa todas as tabelas da Base dos Dados e grava cada uma como uma tabela Delta separada, sem nenhuma transformação, adicionando duas colunas de controle: `_ingerido_em` (data/hora da ingestão) e `_tabela_origem` (de qual tabela original aquele dado veio).

**Por quê**: manter os dados brutos sem alteração é o princípio da camada Bronze - se algo der errado mais na frente, sempre dá para voltar aos dados originais. As colunas de controle ajudam a rastrear e também servem de base para o monitoramento da pipeline (ex: saber quando cada tabela foi atualizada pela última vez).

## Ingestão em streaming

**Decisão**: como a fonte de dados (Base dos Dados) é um dataset histórico e não tem uma torneira de dados chegando ao vivo, a parte de streaming foi resolvida com dois notebooks:

- `src/bronze/simulador_eventos_streaming.py` - gera eventos falsos de "novas medições de desempenho" (no formato da tabela `alunos`) e grava cada um como um arquivo JSON numa pasta de pouso (landing zone), com uma pausa entre um arquivo e outro.
- `src/bronze/ingestao_streaming.py` - usa o Auto Loader do Databricks (`cloudFiles`) para monitorar essa pasta e processar automaticamente qualquer arquivo novo, gravando na tabela `bronze.alfabetizacao.alunos_streaming`.

**Por quê**: essa abordagem demonstra o conceito de streaming pedido no desafio (processamento incremental, sem reler tudo a cada execução, com checkpoint para não perder nem duplicar eventos) de forma honesta sobre a limitação da fonte de dados - em vez de fingir que existe uma API em tempo real que não existe.

**Revisão de código**: essa parte passou por uma revisão que encontrou e corrigiu: risco de erro se a tabela de município estiver vazia, nome de arquivo com caracteres inseguros, falta da opção `cloudFiles.schemaLocation` exigida pelo Auto Loader, e uma contagem de linhas que rodava sem necessidade a cada execução.

## Projeto Google Cloud para acesso aos dados

**Decisão**: foi criado um projeto gratuito no Google Cloud (`tech-challenge-alfabet-3340`), usado exclusivamente como identificador para consultar o BigQuery público da Base dos Dados - não hospeda nenhuma parte da solução.

**Por quê**: a Base dos Dados exige um projeto do Google Cloud vinculado a cada consulta (mesmo gratuita) para controlar a cota de uso. Isso não muda a decisão de usar Databricks (AWS) para a arquitetura da solução - é só a "chave de acesso" à fonte de dados.

**Confirmado**: o acesso funciona no modo gratuito (BigQuery Sandbox), sem precisar de cartão de crédito. Testado com uma consulta na tabela `uf` (retornou as 145 linhas esperadas).

**Como usar**: o ID desse projeto (`tech-challenge-alfabet-3340`) deve ser informado no widget `billing_project_id` dos notebooks `ingestao_bronze.py` ao rodar no Databricks.

## União de alunos batch + streaming na Silver

**Decisão**: o notebook `tratamento_silver.py` agora lê `bronze.alfabetizacao.alunos` (batch) e, se existir, `bronze.alfabetizacao.alunos_streaming` também, unindo as duas com `unionByName(allowMissingColumns=True)` antes de aplicar a regra do ponto de corte.

**Por quê**: antes dessa mudança, os dados que chegavam pelo Auto Loader ficavam só na Bronze e nunca alimentavam Silver/Gold - a ingestão em streaming existia, mas não tinha efeito nenhum no resultado final. A checagem `spark.catalog.tableExists` evita erro em quem ainda não rodou o notebook de streaming nenhuma vez. `allowMissingColumns=True` é necessário porque a tabela de streaming não tem exatamente as mesmas colunas da tabela batch (ex: `timestamp_evento`).

## Scripts de qualidade em `quality/`

**Decisão**: as checagens de qualidade (antes só `print` soltos no fim do notebook Silver) viraram funções reutilizáveis em `quality/validacoes.py` (`checar_duplicidade`, `checar_valores_ausentes`, `checar_chave_estrangeira`), chamadas tanto pela Silver quanto pela Gold. O resultado de cada checagem é gravado em `quality.alfabetizacao.relatorio_qualidade` via `registrar_relatorio`.

**Por quê**: o desafio pede scripts de validação como artefato do repositório, não só prints dentro de um notebook. Gravar o resultado numa tabela (em vez de só imprimir) também é o que permite consultar o histórico de qualidade depois - vira a base do monitoramento pedido no desafio.

## Camada Gold

**Decisão**: o indicador de alfabetização é **calculado a partir dos microdados de alunos** (`silver.alunos`, já com batch + streaming unidos), agregado em três níveis - `gold.indicador_municipio`, `gold.indicador_uf`, `gold.indicador_brasil` -, e comparado com as metas oficiais em `gold.comparacao_meta_resultado` (uma linha por local x ano da meta, de 2024 a 2030, com a diferença até cada meta da trajetória).

**Por quê**: calcular o indicador nós mesmos, em vez de usar uma coluna de indicador pronta que porventura exista nas tabelas `uf`/`municipio` da Base dos Dados, é o que faz a Gold refletir dados novos vindos do streaming - se o indicador fosse só uma cópia de um valor já calculado pelo Inep (uma foto fixa da pesquisa de 2023), o streaming nunca apareceria no resultado final, e a "pipeline híbrida" seria híbrida só até a Bronze.

**Ponto de atenção**: o cálculo não abre o indicador por rede de ensino (usa todos os alunos avaliados do local), porque essa coluna não é usada em nenhum outro ponto já revisado do código de alunos - ao comparar com a meta (que tem uma linha por rede), a mesma taxa calculada é comparada com a meta de cada rede. Se ao rodar contra os dados reais fizer sentido abrir por rede, ajustar `calcular_indicador` para incluir essa coluna no agrupamento.

## Particionamento das tabelas (FinOps)

**Decisão**: só as tabelas com volume relevante e uma coluna de filtro natural foram particionadas - `silver.alunos` por `ano`, `silver.metas` por `abrangencia`, `gold.indicador_municipio` e `gold.comparacao_meta_resultado` por `sigla_uf`/`abrangencia`. Tabelas de dimensão pequenas (`uf`, `municipio`, `indicador_uf`, `indicador_brasil`) ficaram sem partição de propósito.

**Por quê**: particionar tabela pequena cria muitos arquivos minúsculos e piora a performance em vez de ajudar - só vale a pena quando a tabela é grande e a coluna de partição é um filtro comum nas consultas.

## Otimização de queries (OPTIMIZE + ZORDER)

**Decisão**: `tratamento_silver.py` e `indicador_alfabetizacao_gold.py` rodam `OPTIMIZE <tabela> ZORDER BY (id_municipio)` (na Gold, `ZORDER BY (id_municipio, ano)`) logo após escrever `silver.alunos` e `gold.indicador_municipio` - as tabelas onde consultas mais filtram/juntam por município.

**Por quê**: `id_municipio` é a chave mais usada em joins (Gold) e checagens de qualidade (chave estrangeira); ordenar fisicamente os dados por ela reduz quanto cada consulta precisa ler.

**Testado de verdade**: rodando via API do SQL Warehouse contra `silver.alunos` (3.354.666 linhas), o `OPTIMIZE` retornou sucesso mas com `numFilesAdded: 0` / `numFilesRemoved: 0` - o próprio Databricks decidiu que não havia nada a reorganizar, porque a tabela já tem só 2 arquivos (~35 MB), bem abaixo do limiar (`minCubeSize`, ~100 GB) que o otimizador usa para decidir se vale a pena reescrever os dados. Não é um bug: é o comportamento correto e desejado de FinOps - o comando já está no pipeline e passa a compactar/reordenar de verdade conforme o volume de dados crescer, sem gastar processamento hoje à toa.

## Teste de ponta a ponta no Databricks

**O que foi feito**: os quatro notebooks (Bronze, Silver, Gold) e o módulo `quality/validacoes.py` foram rodados de verdade no workspace do Databricks, como Jobs, até a pipeline completa funcionar sem erros - não só revisados por leitura. Isso encontrou uma sequência de bugs reais que não apareceriam só lendo o código:

1. **`basedosdados` não funciona sem navegador**: o pacote autentica no Google abrindo uma aba interativa - impossível num cluster. Trocado por `google-cloud-bigquery` direto, autenticado com uma **service account** dedicada (só com permissão de rodar query no BigQuery - `roles/bigquery.jobUser` + `roles/bigquery.readSessionUser`), cuja chave fica guardada como secret do Databricks (`tech-challenge-gcp.bigquery-key`), nunca em texto puro no notebook ou no repositório.
2. **Conflito de versão do protobuf**: a instalação do pacote antigo (`basedosdados`) puxava uma versão de protobuf incompatível com a já carregada pelo kernel - resolvido com `dbutils.library.restartPython()` logo após o `%pip install`.
3. **`CREATE SCHEMA` sem o catálogo existir**: no Unity Catalog, `CREATE SCHEMA IF NOT EXISTS bronze.alfabetizacao` falha se o catálogo `bronze` não existir ainda - faltava um `CREATE CATALOG IF NOT EXISTS` antes, em todos os notebooks que criam schema (Bronze, Silver, Gold, `registrar_relatorio`).
4. **`quality/validacoes.py` não era importável fora de um Databricks Repo**: com o cabeçalho de notebook (`# Databricks notebook source`), o Databricks trata o arquivo como notebook, não como módulo Python - por isso não dava para fazer `from quality.validacoes import ...`. Corrigido de duas formas: o arquivo virou um módulo Python comum (sem formatação de notebook), e os notebooks de Silver/Gold agora adicionam a raiz do repositório ao `sys.path` manualmente (a partir do próprio caminho do notebook), em vez de depender do Databricks Repos fazer isso sozinho - funciona tanto rodando via Repo quanto via import direto no Workspace.
5. **Metas com edição duplicada**: a tabela `meta_alfabetizacao_municipio` (e as outras duas de meta) tem **duas edições publicadas** para o mesmo município/rede (uma de `ano=2023` e outra de `ano=2024`, confirmado direto no BigQuery: exatamente o dobro de linhas esperado). Sem tratar isso, a meta aparecia duplicada depois de desempilhada por ano. Corrigido mantendo só a edição mais recente (`manter_edicao_mais_recente`, maior `ano`) antes de desempilhar.
6. **Coluna duplicada na Gold**: como `silver.metas` é a união de Brasil/UF/Município, toda linha carrega tanto `sigla_uf` quanto `id_municipio` (nula quando não se aplica). No join de comparação por município (que junta só por `id_municipio`), a `sigla_uf` nula da meta colidia com a `sigla_uf` real do indicador, gerando `COLUMN_ALREADY_EXISTS` na escrita. Corrigido descartando, antes do join, a coluna de geografia que não é a chave usada.
7. **Checagem de qualidade incompleta**: duas checagens de duplicidade (`silver.metas` e `gold.comparacao_meta_resultado`) tinham chave incompleta (faltava `rede` numa, `ano` na outra) - davam falso positivo de duplicidade mesmo com os dados corretos. Ajustadas para refletir a chave real de cada tabela.
8. **Schema da tabela `silver.alunos` não podia mudar**: como essa tabela é recalculada do zero a cada execução (`mode("overwrite")`), e só ganha a coluna `timestamp_evento` quando existem dados de streaming unidos ao batch, a segunda execução (já com streaming) falhou com `DELTA_METADATA_MISMATCH` - o Delta, por padrão, não deixa o schema mudar nem em modo overwrite. Corrigido com `.option("overwriteSchema", "true")`.

**Por quê registrar isso**: nenhum desses bugs seria pego só lendo o código com atenção - todos só apareceram rodando contra dados e infraestrutura reais. É a evidência concreta de que a pipeline foi testada de ponta a ponta, não só desenhada no papel.

**Resultado final confirmado - inclusive o streaming**: Bronze com as 8 tabelas (incluindo `alunos` com as duas edições, ~3,35 milhões de linhas) mais `alunos_streaming` (5 eventos simulados via `simulador_eventos_streaming.py` + Auto Loader). Rodando a Silver de novo depois do streaming, os **5 eventos apareceram unidos aos alunos do batch** (`silver.alunos`: 3.354.666 linhas totais, 5 vindas do streaming) - confirma que a cadeia streaming → Bronze → Silver → Gold funciona de ponta a ponta, não só na teoria. Gold com as 4 tabelas analíticas (`indicador_municipio` com 10.388 linhas, `indicador_uf` com 49, `indicador_brasil` com 2, `comparacao_meta_resultado` com 70.686), e todas as checagens de `quality.alfabetizacao.relatorio_qualidade` passando.

**Volumes do Unity Catalog**: o streaming usa três Volumes gerenciados (`bronze.alfabetizacao.landing_streaming`, `.checkpoints`, `.schema_location`) que precisam existir antes de rodar - criados manualmente (`CREATE VOLUME`) já que os notebooks não criam Volumes sozinhos, só schemas/catálogos.

## Decisões ainda em aberto

- Vídeo executivo (até 5 minutos)
- Enriquecimento com fontes externas (Censo Escolar, IBGE, Atlas do Desenvolvimento Humano) - opcional
- A estimativa de custo no README (seção 7) é qualitativa/por faixa, não um valor exato em R$ - refinar depois de rodar a pipeline de verdade e ver o tamanho real do cluster e a frequência de execução
