# Transformações SQL no Athena

As transformações da Silver e Gold serão SQL executado diretamente no Amazon Athena.
Cada arquivo deve conter uma única instrução SQL, pois o executor atual executa uma
instrução por chamada.

- `bronze/`: DDLs/registro das tabelas brutas no Glue Data Catalog/Athena.
- `silver/`: padronização, tratamento de nulos, dicionário, chaves e joins.
- `gold/`: indicadores por município/UF, metas x resultados e evolução temporal.

Os nomes e tipos reais das colunas devem ser confirmados no schema das tabelas extraídas.
Os arquivos com `TODO` são modelos de trabalho e não devem ser executados.
