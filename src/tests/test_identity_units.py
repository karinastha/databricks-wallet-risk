from wallet360.identity import assign_person_ids, connected_components


def test_connected_components_are_transitive():
    nodes = ["A", "B", "C", "D"]
    got = connected_components(nodes, [("A", "B"), ("B", "C")])
    assert got["A"] == got["B"] == got["C"] == "A" and got["D"] == "D"


def test_person_ids_are_stable_across_reruns():
    clusters = connected_components(["A", "B", "C"], [("A", "B")])
    first = assign_person_ids(clusters)
    again = assign_person_ids(clusters, previous=first)
    assert first == again


def test_new_record_joins_existing_person_and_keeps_its_id():
    first = assign_person_ids(connected_components(["B", "C"], [("B", "C")]))
    # 'A' sorts before 'B' and would change the cluster root; the person_id must not change.
    second = assign_person_ids(connected_components(["A", "B", "C"], [("A", "B"), ("B", "C")]), previous=first)
    assert second["A"] == second["B"] == first["B"]


def test_split_keeps_id_for_the_larger_part():
    first = assign_person_ids(connected_components(["A", "B", "C"], [("A", "B"), ("B", "C")]))
    second = assign_person_ids(connected_components(["A", "B", "C"], [("B", "C")]), previous=first)
    assert second["B"] == second["C"] == first["B"]
    assert second["A"] != first["A"]
