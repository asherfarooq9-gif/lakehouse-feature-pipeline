{# TEST ONLY. Deliberately broken: forgets that a sale can be reported late. #}
{% macro visible_at_cutoff(line, moment) %}
  {{ line }}.invoice_ts < {{ moment }}.cutoff
{% endmacro %}
