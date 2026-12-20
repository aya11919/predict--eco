-- Une ligne par date et segment. Les dimensions catégorie et paiement peuvent se chevaucher.
SELECT purchase_date AS period_date, 'global' AS dimension, 'toutes' AS segment,
       COUNT(*) AS order_count, SUM(is_cancelled) AS cancelled_count,
       SUM(1 - is_cancelled) AS non_cancelled_count,
       SUM(CASE WHEN is_cancelled = 1 THEN payment_amount ELSE 0 END) AS cancelled_amount
FROM orders_base GROUP BY purchase_date
UNION ALL
SELECT b.purchase_date, 'categorie', c.category,
       COUNT(*), SUM(b.is_cancelled), SUM(1 - b.is_cancelled),
       SUM(CASE WHEN b.is_cancelled = 1 THEN c.amount ELSE 0 END)
FROM orders_base b JOIN item_categories c ON b.order_id = c.order_id
GROUP BY b.purchase_date, c.category
UNION ALL
SELECT b.purchase_date, 'paiement', p.payment_type,
       COUNT(*), SUM(b.is_cancelled), SUM(1 - b.is_cancelled),
       SUM(CASE WHEN b.is_cancelled = 1 THEN p.amount ELSE 0 END)
FROM orders_base b JOIN payment_types p ON b.order_id = p.order_id
GROUP BY b.purchase_date, p.payment_type
UNION ALL
SELECT b.purchase_date, 'risque_test', r.risk_level,
       COUNT(*), SUM(b.is_cancelled), SUM(1 - b.is_cancelled),
       SUM(CASE WHEN b.is_cancelled = 1 THEN b.payment_amount ELSE 0 END)
FROM orders_base b JOIN test_risks r ON b.order_id = r.order_id
GROUP BY b.purchase_date, r.risk_level
