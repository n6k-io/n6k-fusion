//! The contract, but for what reads the connection's context: a remote has that of its own login.

n6k_fusion_testing::provider_contract!(crate::remote::OfRemote:
    reads, writes, change_of_no_rows, awkward_strings,
    committed_insert_is_saved, committed_update_is_saved, committed_delete_is_saved,
    rolled_back_writes_are_not_saved, writes_of_a_lost_client_are_not_saved,
    select_filter_hides_rows, changes_reach_only_granted_rows, insert_policy, update_policy,
    update_reaches_by_one_filter_and_checks_by_another, update_with_only_a_check_reaches_every_row,
    ungranted_verbs_are_refused, ungranted_table_is_unreachable,
    errors_of_a_read_do_not_tell_of_hidden_rows, errors_of_an_update_do_not_tell_of_hidden_rows,
    errors_of_a_delete_do_not_tell_of_hidden_rows,
    undeclared_function_in_a_read_is_refused, undeclared_function_in_a_condition_is_refused,
    undeclared_function_in_a_new_value_is_refused, undeclared_types_of_a_declared_function_are_refused,
    integers_are_summed,
);
