#[cfg(test)]
mod embedded_test;

#[cfg(test)]
mod embedded_env_test;

#[cfg(test)]
mod shutdown_order_test;

#[cfg(all(test, feature = "__test_support"))]
mod start_with_transport_test;
