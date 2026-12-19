# Ingestão Batch — Felipe

A fonte é o BigQuery público da Base dos Dados (GCP). A saída é exclusivamente AWS S3.

1. Validar as tabelas de origem.
2. Criar uma consulta SQL para cada tabela em `queries/`.
3. Selecionar somente colunas necessárias, especialmente em `alunos`.
4. Estimar bytes processados antes de executar.
5. Exportar por páginas para Parquet no prefixo Bronze.
6. Registrar `run_id`, linhas, partes e bytes processados.

**Não executar consultas `SELECT *` em tabelas grandes sem avaliar volume e custo.**
