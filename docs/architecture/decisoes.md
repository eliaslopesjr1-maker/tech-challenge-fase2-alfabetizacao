# Decisões técnicas do projeto

Este arquivo registra as principais decisões tomadas durante o desenvolvimento, com o motivo de cada uma. Serve como referência para a documentação final e para a apresentação em vídeo.

## Nuvem e ferramentas

**Decisão**: usar Databricks rodando sobre Azure.

**Por quê**: o Databricks já oferece de forma nativa os três pilares que o desafio pede - armazenamento em formato Delta (bom para a Arquitetura Medalhão), processamento em lote e em streaming na mesma plataforma (Spark Structured Streaming), e um catálogo de dados (Unity Catalog) para organizar as camadas Bronze, Silver e Gold com controle de acesso.

## Fonte de dados

**Decisão**: os dados vêm da plataforma Base dos Dados, que disponibiliza as tabelas do INEP no Google BigQuery.

**Tabelas usadas** (dataset `br_inep_avaliacao_alfabetizacao` no BigQuery):
- `uf`, `municipio`, `meta_alfabetizacao_brasil`, `meta_alfabetizacao_uf`, `meta_alfabetizacao_municipio`, `alunos`

**Tabelas complementares** (dataset `br_bd_diretorios_brasil`), usadas para enriquecer os dados com nome oficial de município/UF:
- `uf`, `municipio`

**Como é acessado**: pacote Python `basedosdados`, que consulta o BigQuery. As tabelas pequenas (metas, município, UF) também podem ser baixadas direto pelo site, sem custo. A tabela `alunos`, por ser grande (quase 4 milhões de linhas), exige um projeto gratuito no Google Cloud para ser consultada via BigQuery.

**Ponto de atenção identificado**: a coluna que representa a sigla do estado tem nomes diferentes entre as tabelas (`sigla_uf` nas tabelas de alfabetização, `sigla` no diretório de UF). Essa diferença precisa ser corrigida na camada Silver antes de juntar as tabelas.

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

**Por quê**: a Base dos Dados exige um projeto do Google Cloud vinculado a cada consulta (mesmo gratuita) para controlar a cota de uso. Isso não muda a decisão de usar Databricks + Azure para a arquitetura da solução - é só a "chave de acesso" à fonte de dados.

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

## Decisões ainda em aberto

- Vídeo executivo (até 5 minutos)
- Enriquecimento com fontes externas (Censo Escolar, IBGE, Atlas do Desenvolvimento Humano) - opcional
- A estimativa de custo no README (seção 7) é qualitativa/por faixa, não um valor exato em R$ - refinar depois de rodar a pipeline de verdade e ver o tamanho real do cluster e a frequência de execução
