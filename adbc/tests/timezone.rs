use arrow_array::TimestampMicrosecondArray;
use arrow_cast::display::array_value_to_string;

#[test]
fn supports_named_timezones_emitted_by_the_kernel() {
    let values = TimestampMicrosecondArray::from(vec![Some(0)]).with_timezone("Etc/UTC");

    assert_eq!(
        array_value_to_string(&values, 0).unwrap(),
        "1970-01-01T00:00:00Z"
    );
}
