{% for item in var('cutoffs') %}
select cast('{{ item.cutoff }}' as timestamp) as cutoff, '{{ item.split }}' as split
{% if not loop.last %}union all{% endif %}
{% endfor %}
