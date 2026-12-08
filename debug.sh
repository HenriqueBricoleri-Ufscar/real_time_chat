echo "========== DEPLOYMENTS =========="
kubectl --context kind-real-time-chat get deployments

echo
echo "========== PODS =========="
kubectl --context kind-real-time-chat get pods -o wide

echo
echo "========== SERVICES =========="
kubectl --context kind-real-time-chat get services

echo
echo "========== HPA =========="
kubectl --context kind-real-time-chat get hpa

echo
echo "========== PVC =========="
kubectl --context kind-real-time-chat get pvc