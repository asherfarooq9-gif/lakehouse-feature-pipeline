{# The leakage guard. A line may be used at a cutoff only if the sale had happened AND we had received it. #}
{% macro visible_at_cutoff(line, moment) %}
  {{ line }}.invoice_ts < {{ moment }}.cutoff and {{ line }}.known_at <= {{ moment }}.cutoff
{% endmacro %}
