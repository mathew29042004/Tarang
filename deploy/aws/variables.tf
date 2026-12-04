variable "region" {
  description = "AWS region (Mumbai is closest to Tamil Nadu)."
  type        = string
  default     = "ap-south-1"
}

variable "env" {
  type    = string
  default = "bench"
}

variable "owner" {
  description = "Tag for cost tracking."
  type        = string
  default     = "tarang"
}

variable "kubernetes_version" {
  type    = string
  default = "1.33"
}

variable "data_instance_type" {
  description = "Kafka brokers and ClickHouse."
  type        = string
  default     = "r6i.xlarge"
}

variable "compute_instance_types" {
  description = "Flink TaskManagers and the simulator (spot)."
  type        = list(string)
  default     = ["c6i.2xlarge", "c6a.2xlarge", "c7i.2xlarge"]
}

variable "compute_nodes" {
  type    = number
  default = 4
}
