-- Consultas usadas como fonte do dashboard no Power BI.
-- Banco: PostgreSQL | Tabela: vendas_limpas
-- COUNT(*) = vendas (linhas) | SUM(quantidade) = unidades vendidas

-- Indicadores gerais (cartões)
SELECT
    COUNT(*)                        AS vendas,
    SUM(quantidade)                 AS unidades,
    SUM(faturamento)                AS faturamento_total,
    ROUND(AVG(faturamento), 2)      AS ticket_medio,
    COUNT(DISTINCT vendedor)        AS vendedores,
    COUNT(DISTINCT produto)         AS produtos
FROM vendas_limpas;

-- Faturamento por loja
SELECT
    loja,
    COUNT(*)            AS vendas,
    SUM(quantidade)     AS unidades,
    SUM(faturamento)    AS faturamento
FROM vendas_limpas
GROUP BY loja
ORDER BY faturamento DESC;

-- Faturamento por categoria
SELECT
    categoria,
    COUNT(*)            AS vendas,
    SUM(quantidade)     AS unidades,
    SUM(faturamento)    AS faturamento
FROM vendas_limpas
GROUP BY categoria
ORDER BY faturamento DESC;

-- Top 5 produtos por faturamento
SELECT
    produto,
    SUM(quantidade)     AS unidades,
    SUM(faturamento)    AS faturamento
FROM vendas_limpas
GROUP BY produto
ORDER BY faturamento DESC
LIMIT 5;

-- Desempenho dos vendedores
SELECT
    vendedor,
    COUNT(*)            AS vendas,
    SUM(faturamento)    AS faturamento,
    ROUND(AVG(faturamento), 2) AS ticket_medio
FROM vendas_limpas
GROUP BY vendedor
ORDER BY faturamento DESC;

-- Evolução diária do faturamento
SELECT
    data_venda,
    SUM(faturamento)    AS faturamento,
    SUM(quantidade)     AS unidades
FROM vendas_limpas
GROUP BY data_venda
ORDER BY data_venda;

-- Formas de pagamento
SELECT
    forma_pagamento,
    COUNT(*)            AS vendas,
    SUM(faturamento)    AS faturamento
FROM vendas_limpas
GROUP BY forma_pagamento
ORDER BY faturamento DESC;
