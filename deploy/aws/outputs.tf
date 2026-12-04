output "cluster_name" {
  value = module.eks.cluster_name
}

output "kubeconfig_command" {
  value = "aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name}"
}

output "lake_bucket" {
  description = "Replace <lake-bucket> in deploy/k8s/overlays/aws with this."
  value       = aws_s3_bucket.lake.bucket
}

output "flink_role_arn" {
  description = "Replace <flink-role-arn> in deploy/k8s/overlays/aws with this."
  value       = module.flink_irsa.iam_role_arn
}
